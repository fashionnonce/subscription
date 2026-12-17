// 零成本订阅生成器：把若干上游订阅源归一化为 Shadowsocks JSON 数组。
// 无第三方依赖，由 .github/workflows/node-subscription.yml 每小时调用。
// 上游地址通过仓库 Variable NODE_SOURCES 配置（每行一个 https 地址）。
// 注意：本项目的 core 只支持 Shadowsocks，ss:// 与 Shadowsocks JSON 之外的协议会被忽略。
import { readFile, writeFile } from "node:fs/promises";

const OUTPUT = "subscription.json";
const MAX_NODES = 40;
const TIMEOUT_MS = 8_000;

function parseSources(env) {
  return (env || "")
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line && !line.startsWith("#") && line.startsWith("https://"));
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

function parseSsUri(uri) {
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
    };
  } catch {
    return null;
  }
}

function collectJson(value, out) {
  if (Array.isArray(value)) {
    for (const item of value) collectJson(item, out);
  } else if (value && typeof value === "object") {
    if (value.server && value.server_port && value.password && value.method) {
      out.push({
        server: value.server,
        server_port: value.server_port,
        password: value.password,
        method: value.method,
        remarks: value.remarks || "",
      });
    } else {
      for (const item of Object.values(value)) collectJson(item, out);
    }
  }
}

function extract(text) {
  const nodes = [];
  if (text.startsWith("{") || text.startsWith("[")) {
    try {
      collectJson(JSON.parse(text), nodes);
    } catch {
      return nodes;
    }
  } else {
    for (const line of decodeLinks(text).split(/\r?\n/)) {
      const trimmed = line.trim();
      if (trimmed.startsWith("ss://")) {
        const node = parseSsUri(trimmed);
        if (node) nodes.push(node);
      }
    }
  }
  return nodes;
}

function normalize(nodes) {
  const seen = new Set();
  const result = [];
  for (const node of nodes) {
    const server = String(node.server).trim();
    const port = Number(node.server_port);
    const password = String(node.password);
    const method = String(node.method).trim();
    if (!server || server.length > 253 || !Number.isInteger(port) || port < 1 || port > 65535) continue;
    if (!password || !method) continue;
    const key = `${server}:${port}:${password}:${method}`;
    if (seen.has(key)) continue;
    seen.add(key);
    result.push({
      server,
      server_port: port,
      password,
      method,
      remarks: String(node.remarks || `${server}:${port}`).slice(0, 64),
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

const nodes = [];
for (const url of sources) {
  try {
    nodes.push(...extract(await fetchText(url)));
  } catch (error) {
    console.warn(`跳过订阅源 ${url}: ${error.message}`);
  }
}

const profiles = normalize(nodes);
if (!profiles.length) {
  console.warn("未获取到有效 Shadowsocks 节点，保留现有 subscription.json，避免线上节点池被清空");
  process.exit(0);
}

const next = `${JSON.stringify(profiles, null, 2)}\n`;
let previous = "";
try {
  previous = await readFile(OUTPUT, "utf8");
} catch {
  // 首次生成
}
if (next !== previous) await writeFile(OUTPUT, next);
console.log(`已生成 ${profiles.length} 个节点`);
