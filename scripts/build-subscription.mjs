// 从 zhuhaiuk/free-nodes 与 Barabama/FreeNodes 抓取全部节点，
// 在 GitHub Actions 中先做 TCP 连通性初筛，再用 Xray-core 做真实代理探测，
// 仅将真正能代理流量的节点按全球大区均衡发布为 subscription.json。
// Node 24 运行；输出保留原始分享链接，并对 Shadowsocks 节点额外输出兼容字段。
import { appendFileSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import net from "node:net";
import { proxyProbe } from "./proxy-probe.mjs";

const OUTPUT = "subscription.json";
const STABILITY_FILE = "node-stability.json";
const STABILITY_PENALTY_MS = 25;
const MAX_STREAK_BONUS = 5;
const STABILITY_TTL_MS = 7 * 24 * 60 * 60 * 1000;
const PROXY_PROBE_LIMIT = 900;
const FETCH_TIMEOUT_MS = 15_000;
const MAX_SOURCE_CHARS = 2 * 1024 * 1024;
const CONNECT_TIMEOUT_MS = 3_000;
const PROBE_CONCURRENCY = 100;
const MAX_NODES = 500;
const PER_COUNTRY = 30;
// 大区轮询发布，避免 Actions 所在地区的低延迟节点占满名额，保证全球用户都能匹配到本地节点
const REGION_ORDER = ["APAC", "EUROPE", "AMERICAS", "MEA", "OTHER"];
const REGION_COUNTRIES = {
  APAC: new Set(["AU","BD","CN","HK","ID","IN","JP","KH","KR","LA","LK","MM","MN","MO","MY","NP","NZ","PH","PK","SG","TH","TW","VN"]),
  EUROPE: new Set(["AT","BE","BG","CH","CY","CZ","DE","DK","EE","ES","FI","FR","GB","GR","HR","HU","IE","IS","IT","LT","LU","LV","MT","NL","NO","PL","PT","RO","RS","RU","SE","SI","SK","TR","UA"]),
  AMERICAS: new Set(["AR","BO","BR","CA","CL","CO","CR","DO","EC","GT","JM","MX","PA","PE","PR","PY","TT","US","UY","VE"]),
  MEA: new Set(["AE","BH","CI","DZ","EG","ET","GH","IL","JO","KE","KW","LB","MA","NG","OM","QA","SA","SN","TZ","UG","ZA"]),
};

function regionOf(country) {
  const code = String(country || "").toUpperCase();
  for (const region of REGION_ORDER) {
    if (REGION_COUNTRIES[region]?.has(code)) return region;
  }
  return "OTHER";
}

const RAW_BASE = process.env.RAW_BASE || "https://raw.githubusercontent.com";

function report(line) {
  console.log(line);
  if (process.env.GITHUB_STEP_SUMMARY) {
    try {
      appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${line}\n`);
    } catch {
      // ignore
    }
  }
}

const REPO_SOURCES = [
  {
    owner: "zhuhaiuk",
    repo: "free-nodes",
    branch: "main",
    files: ["nodes.txt", "extra_nodes.txt"],
  },
  {
    owner: "Barabama",
    repo: "FreeNodes",
    branch: "main",
    dir: "nodes",
  },
];

const COUNTRY_CODES = new Set([
  "AE", "AR", "AT", "AU", "BD", "BE", "BR", "CA", "CH", "CL", "CN", "CO", "CZ", "DE",
  "DK", "EG", "ES", "FI", "FR", "GB", "HK", "ID", "IE", "IL", "IN", "IT", "JP", "KH",
  "KR", "KZ", "LA", "LK", "MM", "MX", "MY", "NG", "NL", "NO", "NZ", "PH", "PL", "PT",
  "RO", "RU", "SA", "SE", "SG", "TH", "TR", "TW", "UA", "US", "VN", "ZA",
]);

async function fetchText(url, timeoutMs = FETCH_TIMEOUT_MS) {
  const response = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  const text = await response.text();
  if (text.length > MAX_SOURCE_CHARS) throw new Error("response too large");
  return text.trim();
}

function rawUrl(owner, repo, branch, path) {
  if (RAW_BASE.includes("{owner}")) {
    return RAW_BASE.replace("{owner}", owner)
      .replace("{repo}", repo)
      .replace("{branch}", branch)
      .replace("{path}", path);
  }
  return `${RAW_BASE}/${owner}/${repo}/${branch}/${path}`;
}

async function listSourceUrls(source) {
  if (source.files) {
    return source.files.map((file) =>
      rawUrl(source.owner, source.repo, source.branch, file),
    );
  }
  const api = `https://api.github.com/repos/${source.owner}/${source.repo}/contents/${source.dir}?ref=${source.branch}`;
  const items = JSON.parse(await fetchText(api));
  if (!Array.isArray(items)) throw new Error(`unexpected directory listing for ${api}`);
  return items
    .filter((item) => item.type === "file" && item.name.endsWith(".txt"))
    .map((item) => rawUrl(source.owner, source.repo, source.branch, `nodes/${item.name}`));
}

function decodeLinksText(text) {
  const trimmed = text.trim();
  if (!trimmed) return "";
  if (trimmed.includes("://")) return trimmed;
  try {
    return Buffer.from(trimmed.replace(/\s/g, ""), "base64").toString("utf8");
  } catch {
    return "";
  }
}

function countryFromFlag(fragment) {
  const flag = fragment.match(/[\u{1F1E6}-\u{1F1FF}]{2}/u)?.[0];
  if (!flag) return "";
  const code = [...flag]
    .map((ch) => String.fromCharCode(0x41 + ch.codePointAt(0) - 0x1f1e6))
    .join("");
  return COUNTRY_CODES.has(code) ? code : "";
}

function extractCountry(fragment, query = "") {
  let decoded = "";
  try {
    decoded = decodeURIComponent(fragment || "");
  } catch {
    decoded = fragment || "";
  }
  const flag = countryFromFlag(decoded);
  if (flag) return flag;
  const tokens = decoded.toUpperCase().split(/[^A-Z]+/);
  for (const token of tokens) {
    if (COUNTRY_CODES.has(token)) return token;
  }
  const queryCountry = new URLSearchParams(query).get("country")?.toUpperCase() || "";
  return COUNTRY_CODES.has(queryCountry) ? queryCountry : "";
}

function parseSsUserInfo(userInfo) {
  if (!userInfo) return null;
  let decoded = userInfo;
  try {
    decoded = Buffer.from(userInfo, "base64url").toString("utf8");
  } catch {
    // already plain method:password
  }
  const sep = decoded.indexOf(":");
  if (sep <= 0) return null;
  return { method: decoded.slice(0, sep), password: decoded.slice(sep + 1) };
}

function makeSsUri(server, port, method, password, remarks, country) {
  const userInfo = Buffer.from(`${method}:${password}`).toString("base64url");
  const host = server.includes(":") && !server.startsWith("[") ? `[${server}]` : server;
  const fragment = encodeURIComponent(remarks || `${server}:${port}`);
  return `ss://${userInfo}@${host}:${port}#${fragment}`;
}

function parseUri(uri, fallbackCountry = "") {
  const match = uri.match(/^([a-z0-9+.-]+):\/\/([^/?#]*)([^?#]*)(?:\?([^#]*))?(?:#(.*))?$/i);
  if (!match) return null;
  const scheme = match[1].toLowerCase();
  const authority = match[2];
  const query = match[4] || "";
  const fragment = match[5] || "";
  const at = authority.lastIndexOf("@");
  const hostPort = at >= 0 ? authority.slice(at + 1) : authority;
  let host;
  let portStr;
  if (hostPort.startsWith("[")) {
    const end = hostPort.indexOf("]");
    if (end < 0) return null;
    host = hostPort.slice(1, end);
    portStr = hostPort.slice(end + 2);
  } else {
    const colon = hostPort.lastIndexOf(":");
    if (colon < 0) return null;
    host = hostPort.slice(0, colon);
    portStr = hostPort.slice(colon + 1);
  }
  const port = Number(portStr);
  if (!host || host.length > 253 || !Number.isInteger(port) || port < 1 || port > 65535) {
    return null;
  }
  let remarks = "";
  try {
    remarks = decodeURIComponent(fragment).trim();
  } catch {
    remarks = fragment.trim();
  }
  const node = {
    uri,
    scheme,
    server: host,
    server_port: port,
    remarks: remarks.slice(0, 64),
    country: extractCountry(fragment, query) || fallbackCountry,
  };
  if (scheme === "ss") {
    const ss = parseSsUserInfo(at >= 0 ? authority.slice(0, at) : "");
    if (ss) Object.assign(node, ss);
  }
  return node;
}

function collectJson(value, out, country) {
  if (Array.isArray(value)) {
    for (const item of value) collectJson(item, out, country);
  } else if (value && typeof value === "object") {
    if (value.uri && typeof value.uri === "string") {
      const node = parseUri(value.uri.trim(), country);
      if (node) out.push(node);
      return;
    }
    const server = String(value.server || "").trim();
    const port = Number(value.server_port);
    const password = String(value.password || "");
    const method = String(value.method || "").trim();
    if (server && Number.isInteger(port) && port >= 1 && port <= 65535 && password && method) {
      const nodeCountry = String(value.country || country || "").toUpperCase();
      const remarks = String(value.remarks || `${server}:${port}`).slice(0, 64);
      const uri = makeSsUri(server, port, method, password, remarks, nodeCountry);
      const node = parseUri(uri, nodeCountry);
      if (node) out.push(node);
    } else {
      for (const item of Object.values(value)) collectJson(item, out, country);
    }
  }
}

function extractNodes(text, fallbackCountry = "") {
  const nodes = [];
  const trimmed = text.trim();
  if (!trimmed) return nodes;
  if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
    try {
      collectJson(JSON.parse(trimmed), nodes, fallbackCountry);
    } catch {
      // ignore invalid JSON payload
    }
    return nodes;
  }
  for (const line of decodeLinksText(trimmed).split(/\r?\n/)) {
    const uri = line.trim();
    if (!uri.includes("://")) continue;
    const node = parseUri(uri, fallbackCountry);
    if (node) nodes.push(node);
  }
  return nodes;
}

function probe(host, port) {
  return new Promise((resolve) => {
    const start = Date.now();
    const socket = net.createConnection({ host, port });
    let done = false;
    const finish = (delay) => {
      if (done) return;
      done = true;
      socket.destroy();
      resolve(delay);
    };
    socket.setTimeout(CONNECT_TIMEOUT_MS);
    socket.once("connect", () => finish(Date.now() - start));
    socket.once("timeout", () => finish(null));
    socket.once("error", () => finish(null));
  });
}

async function probeEndpoints(endpoints) {
  const results = new Map();
  let next = 0;
  const workers = Array.from(
    { length: Math.min(PROBE_CONCURRENCY, endpoints.length) },
    async () => {
      while (true) {
        const index = next++;
        if (index >= endpoints.length) break;
        const endpoint = endpoints[index];
        const delay = await probe(endpoint.host, endpoint.port);
        if (delay !== null) results.set(`${endpoint.host}:${endpoint.port}`, delay);
      }
    },
  );
  await Promise.all(workers);
  return results;
}

async function loadStability() {
  try {
    const data = JSON.parse(await readFile(STABILITY_FILE, "utf8"));
    const now = Date.now();
    const clean = {};
    for (const [uri, info] of Object.entries(data || {})) {
      const streak = Number(info?.streak || 0);
      const lastPass = Number(info?.lastPass || 0);
      if (streak > 0 && now - lastPass <= STABILITY_TTL_MS) {
        clean[uri] = { streak, lastPass, lastDelay: Number(info.lastDelay || 0) };
      }
    }
    return clean;
  } catch {
    return {};
  }
}

// 按大区轮询排列候选，保证真实代理探测名额不被单一区域占满
function balancedForProbe(items) {
  const groups = new Map();
  for (const item of items) {
    const region = regionOf(item.node.country);
    if (!groups.has(region)) groups.set(region, []);
    groups.get(region).push(item);
  }
  const regions = REGION_ORDER.filter((region) => groups.has(region))
    .concat([...groups.keys()].filter((region) => !REGION_ORDER.includes(region)).sort());
  for (const list of groups.values()) list.sort((a, b) => (a.delay || 0) - (b.delay || 0));
  const cursors = new Map(regions.map((region) => [region, 0]));
  const result = [];
  let more = true;
  while (more) {
    more = false;
    for (const region of regions) {
      const list = groups.get(region);
      const index = cursors.get(region);
      if (index < list.length) {
        result.push(list[index]);
        cursors.set(region, index + 1);
        more = true;
      }
    }
  }
  return result;
}

function toOutput(node, delay, region) {
  const out = {
    uri: node.uri,
    remarks: node.remarks,
    country: node.country,
    region,
    delay,
  };
  if (node.scheme === "ss" && node.method && node.password) {
    out.server = node.server;
    out.server_port = node.server_port;
    out.method = node.method;
    out.password = node.password;
  }
  return out;
}

async function main() {
  const urls = [];
  for (const source of REPO_SOURCES) {
    try {
      urls.push(...(await listSourceUrls(source)));
    } catch (error) {
      console.warn(`跳过源仓库目录 ${source.owner}/${source.repo}: ${error.message}`);
    }
  }
  report(`已发现 ${urls.length} 个节点文件`);

  const rawNodes = [];
  const results = await Promise.allSettled(urls.map((url) => fetchText(url)));
  results.forEach((result, index) => {
    if (result.status === "fulfilled") {
      rawNodes.push(...extractNodes(result.value));
    } else {
      console.warn(`跳过节点文件 ${urls[index]}: ${result.reason?.message || result.reason}`);
    }
  });

  const seenUris = new Set();
  const candidates = rawNodes.filter((node) => {
    if (seenUris.has(node.uri)) return false;
    seenUris.add(node.uri);
    return true;
  });
  const endpoints = [...new Map(candidates.map((n) => [`${n.server}:${n.server_port}`, {
    host: n.server,
    port: n.server_port,
  }])).values()];
  report(`解析到 ${candidates.length} 个去重节点，${endpoints.length} 个独立端点`);

  const latencies = await probeEndpoints(endpoints);
  report(`TCP 连通性测试通过 ${latencies.size}/${endpoints.length} 个端点`);

  const tcpAlive = candidates
    .filter((node) => latencies.has(`${node.server}:${node.server_port}`))
    .map((node) => ({ node, delay: latencies.get(`${node.server}:${node.server_port}`) }));

  if (tcpAlive.length === 0) {
    console.warn("没有通过 TCP 连通性测试的节点，保留现有 subscription.json");
    return;
  }

  // 同一 host:port 可能有多个分享链接变体，代理探测只测每个端点一次
  const seenTcpEndpoints = new Set();
  const tcpUnique = tcpAlive.filter(({ node }) => {
    const key = `${node.server}:${node.server_port}`;
    if (seenTcpEndpoints.has(key)) return false;
    seenTcpEndpoints.add(key);
    return true;
  });
  report(`TCP 可达端点去重后 ${tcpUnique.length} 个节点`);

  let proxyDelays = null;
  let probeNodes = [];
  if (process.env.SKIP_PROXY_PROBE !== "1") {
    try {
      probeNodes = balancedForProbe(tcpUnique).map((item) => item.node);
      proxyDelays = await proxyProbe(probeNodes);
    } catch (error) {
      report(`真实代理探测不可用（${error.message}），回退到 TCP 初筛结果`);
    }
  }

  const alive = tcpUnique
    .map((item) => ({ node: item.node, delay: proxyDelays?.get(item.node.uri) ?? item.delay }))
    .filter((item) => proxyDelays === null || proxyDelays.has(item.node.uri))
    .sort((a, b) => a.delay - b.delay);

  if (alive.length === 0) {
    report("没有通过真实代理探测的节点，保留现有 subscription.json");
    return;
  }

  // 同一 host:port 可能有多个分享链接变体，只保留延迟最优的一个，避免单一节点刷屏
  const seenEndpoints = new Set();
  const uniqueAlive = alive.filter(({ node }) => {
    const key = `${node.server}:${node.server_port}`;
    if (seenEndpoints.has(key)) return false;
    seenEndpoints.add(key);
    return true;
  });

  // 更新节点稳定性记录：连续通过的节点在排序中获得适度奖励，失败或过期的被移除
  const stability = await loadStability();
  const nextStability = { ...stability };
  const proxyPassedUris = new Set(proxyDelays ? proxyDelays.keys() : []);
  if (proxyDelays) {
    for (const item of uniqueAlive) {
      const prev = stability[item.node.uri];
      nextStability[item.node.uri] = {
        streak: prev ? Math.min(prev.streak + 1, 99) : 1,
        lastPass: Date.now(),
        lastDelay: item.delay,
      };
    }
    for (const node of probeNodes.slice(0, PROXY_PROBE_LIMIT)) {
      if (!proxyPassedUris.has(node.uri)) delete nextStability[node.uri];
    }
    await writeFile(STABILITY_FILE, `${JSON.stringify(nextStability, null, 2)}\n`);
  }
  const stabilityScore = (item) => {
    const streak = nextStability[item.node.uri]?.streak || 0;
    return item.delay - Math.min(streak, MAX_STREAK_BONUS) * STABILITY_PENALTY_MS;
  };

  const groups = new Map(REGION_ORDER.map((region) => [region, []]));
  for (const item of uniqueAlive) {
    groups.get(regionOf(item.node.country)).push(item);
  }
  for (const list of groups.values()) list.sort((a, b) => stabilityScore(a) - stabilityScore(b));

  const published = [];
  const perCountry = new Map();
  let hasMore = true;
  while (published.length < MAX_NODES && hasMore) {
    hasMore = false;
    for (const region of REGION_ORDER) {
      const list = groups.get(region);
      while (list.length > 0) {
        const { node, delay } = list.shift();
        const country = node.country || "unknown";
        if ((perCountry.get(country) || 0) >= PER_COUNTRY) continue;
        perCountry.set(country, (perCountry.get(country) || 0) + 1);
        published.push(toOutput(node, delay, region));
        hasMore = true;
        break;
      }
      if (published.length >= MAX_NODES) break;
    }
  }

  const distribution = published.reduce((acc, item) => {
    const key = item.region;
    acc[key] = (acc[key] || 0) + 1;
    return acc;
  }, {});
  report(`发布 ${published.length} 个节点: ${JSON.stringify(distribution)}`);
  if (published.length < 30 || (distribution.APAC || 0) < 2) {
    console.log(`::warning::可用节点偏少或 APAC 覆盖不足: total=${published.length}, APAC=${distribution.APAC || 0}`);
  }
  try {
    const existingReport = JSON.parse(await readFile("probe-report.json", "utf8"));
    await writeFile(
      "probe-report.json",
      `${JSON.stringify({
        ...existingReport,
        published: published.length,
        regions: distribution,
        stabilityEntries: Object.keys(nextStability).length,
      }, null, 2)}\n`,
    );
  } catch {
    // probe-report.json may not exist when proxy probe is skipped
  }

  const next = `${JSON.stringify(published, null, 2)}\n`;
  let previous = "";
  try {
    previous = await readFile(OUTPUT, "utf8");
  } catch {
    // first run
  }
  if (next !== previous) await writeFile(OUTPUT, next);
}

await main();
