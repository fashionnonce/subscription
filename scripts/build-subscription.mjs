// 零成本订阅生成器：把若干上游订阅源归一化为 Shadowsocks JSON 数组。
// 无第三方依赖，由 .github/workflows/node-subscription.yml 每小时调用。
// 上游地址通过仓库 Variable NODE_SOURCES 配置（每行一个 https 地址）。
// 若某行是 by-country 的 v2ray-base64-CC.txt，会自动展开为全部 COUNTRY_CODES，
// 并给每个节点打上 country 标签，供 App 按地区优先 + 实测延迟选点。
// 注意：本项目的 core 只支持 Shadowsocks，ss:// 与 Shadowsocks JSON 之外的协议会被忽略。
import { readFile, writeFile } from "node:fs/promises";

const OUTPUT = "subscription.json";
const TIMEOUT_MS = 8_000;
// 上游 by-country 提供的国家档位（小写国家码用于文件名）
const COUNTRY_CODES = [
  "AU", "CA", "CH", "DE", "HK", "IN", "JP", "KR", "MX", "MY", "SG", "TH", "TW", "US",
];
// 每个国家/源最多保留的节点数。免费节点存活率很低且按批次排列，
// 必须给每国足够多的候选，App 端才能实测筛出活节点；顺序取前几个会整批踩到失效节点。
const PER_COUNTRY = 40;
// 全局节点上限（App 端会再按地区优先 + 实测延迟筛到最终少量）
const MAX_NODES = 300;

/**
 * 解析 NODE_SOURCES。对 by-country 的 v2ray-base64-CC.txt 行，提取 URL 模板并展开为全部国家；
 * 其它行按原样作为无国家标签的源保留。
 * @returns {{url: string, country: string}[]}
 */
function parseSources(env) {
  const lines = (env || "")
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line && !line.startsWith("#") && line.startsWith("https://"));

  const sources = [];
  const templates = new Set();
  for (const line of lines) {
    const match = line.match(/v2ray-base64-([A-Z]{2})\.txt/i);
    if (match) {
      templates.add(line.replace(new RegExp(`v2ray-base64-${match[1]}\\.txt`, "i"), "v2ray-base64-{CC}.txt"));
    } else {
      sources.push({ url: line, country: "" });
    }
  }
  for (const template of templates) {
    for (const cc of COUNTRY_CODES) {
      sources.push({ url: template.replace("{CC}", cc), country: cc });
    }
  }

  const seen = new Set();
  return sources.filter((source) => {
    if (seen.has(source.url)) return false;
    seen.add(source.url);
    return true;
  });
}

async function fetchText(url) {
  const response = await fetch(url, { signal: AbortSignal.timeout(TIMEOUT_MS) });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  const text = await response.text();
  if (text.length > 512 * 1024) throw new Error("response too large");
  return text.trim();
}

function decodeLinks(text) {
  if (text.includes("ss://")) return text;
  return Buffer.from(text.replace(/\s/g, ""), "base64").toString("utf8");
}

function parseSsUri(uri, country) {
  const [main, ...fragment] = uri.split("#");
  const remarks = decodeURIComponent(fragment.join("#") || "").trim();
  const queryIndex = main.indexOf("?");
  const body = (queryIndex >= 0 ? main.slice(0, queryIndex) : main).slice(5);
  try {
    if (body.includes("@")) {
      const at = body.lastIndexOf("@");
      const userInfo = Buffer.from(body.slice(0, at), "base64url").toString("utf8");
      const separator = userInfo.indexOf(":");
      if (separator < 0) return null;
      const hostPort = body.slice(at + 1);
      const colon = hostPort.lastIndexOf(":");
      return {
        server: hostPort.slice(0, colon),
        server_port: Number(hostPort.slice(colon + 1)),
        password: userInfo.slice(separator + 1),
        method: userInfo.slice(0, separator),
        remarks,
        country,
      };
    }
    const match = Buffer.from(body, "base64url").toString("utf8").match(/^(.+?):(.*)@(.+?):(\d+)$/);
    if (!match) return null;
    return {
      server: match[3],
      server_port: Number(match[4]),
      password: match[2],
      method: match[1],
      remarks,
      country,
    };
  } catch {
    return null;
  }
}

function collectJson(value, out, country) {
  if (Array.isArray(value)) {
    for (const item of value) collectJson(item, out, country);
  } else if (value && typeof value === "object") {
    if (value.server && value.server_port && value.password && value.method) {
      out.push({
        server: value.server,
        server_port: value.server_port,
        password: value.password,
        method: value.method,
        remarks: value.remarks || "",
        country: value.country || country,
      });
    } else {
      for (const item of Object.values(value)) collectJson(item, out, country);
    }
  }
}

function extract(text, country) {
  const nodes = [];
  if (text.startsWith("{") || text.startsWith("[")) {
    try {
      collectJson(JSON.parse(text), nodes, country);
    } catch {
      return nodes;
    }
  } else {
    for (const line of decodeLinks(text).split(/\r?\n/)) {
      const trimmed = line.trim();
      if (trimmed.startsWith("ss://")) {
        const node = parseSsUri(trimmed, country);
        if (node) nodes.push(node);
      }
    }
  }
  return nodes;
}

// 确定性洗牌：同一份输入每次生成结果一致，避免工作流无谓提交；
// 同时让候选分散到不同批次，而不是整批取到同一批失效节点。
function shuffleInPlace(array, seed = 0) {
  let state = seed >>> 0 || 1;
  const next = () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) / 4294967296;
  };
  for (let i = array.length - 1; i > 0; i--) {
    const j = Math.floor(next() * (i + 1));
    [array[i], array[j]] = [array[j], array[i]];
  }
  return array;
}

function normalize(nodes, seed) {
  const seen = new Set();
  const perCountry = new Map();
  const result = [];
  // 先整体打乱，打破"文件前几行同属一批失效节点"的规律性
  for (const node of shuffleInPlace([...nodes], seed)) {
    const server = String(node.server).trim();
    const port = Number(node.server_port);
    const password = String(node.password);
    const method = String(node.method).trim();
    if (!server || server.length > 253 || !Number.isInteger(port) || port < 1 || port > 65535) continue;
    if (!password || !method) continue;
    const key = `${server}:${port}:${password}:${method}`;
    if (seen.has(key)) continue;
    const country = String(node.country || "").toUpperCase();
    const used = perCountry.get(country) || 0;
    if (used >= PER_COUNTRY) continue;
    seen.add(key);
    perCountry.set(country, used + 1);
    result.push({
      server,
      server_port: port,
      password,
      method,
      remarks: String(node.remarks || `${server}:${port}`).slice(0, 64),
      country,
    });
    if (result.length >= MAX_NODES) break;
  }
  return result;
}

const sources = parseSources(process.env.NODE_SOURCES);
if (!sources.length) {
  console.log("NODE_SOURCES 未配置，保留现有 subscription.json");
  process.exit(0);
}

// 通用大池：上游按批次排列，存活率很低但基数大，配合打乱可稳定筛出少量活节点。
// 与 by-country 文件互补，避免某一批失效时整个节点池全军覆没。
const GENERAL_SOURCE = "https://cdn.jsdelivr.net/gh/Au1rxx/free-vpn-subscriptions@main/output/protocol/shadowsocks/v2ray-base64-0001.txt";
if (!sources.some((s) => s.url === GENERAL_SOURCE)) {
  sources.push({ url: GENERAL_SOURCE, country: "" });
}

const nodes = [];
for (const { url, country } of sources) {
  try {
    nodes.push(...extract(await fetchText(url), country));
  } catch (error) {
    console.warn(`跳过订阅源 ${url}: ${error.message}`);
  }
}

// 以 UTC 日期为种子：同一天内结果稳定（不触发无谓提交），跨天轮换抽样批次。
const seed = Math.floor(Date.now() / 86400000);
const profiles = normalize(nodes, seed);
if (!profiles.length) {
  console.warn("未获取到有效 Shadowsocks 节点，保留现有 subscription.json，避免线上节点池被清空");
  process.exit(0);
}

const byCountry = profiles.reduce((acc, p) => {
  const key = p.country || "unknown";
  acc[key] = (acc[key] || 0) + 1;
  return acc;
}, {});
console.log(`已生成 ${profiles.length} 个节点，分布: ${JSON.stringify(byCountry)}`);

const next = `${JSON.stringify(profiles, null, 2)}\n`;
let previous = "";
try {
  previous = await readFile(OUTPUT, "utf8");
} catch {
  // 首次生成
}
if (next !== previous) await writeFile(OUTPUT, next);
