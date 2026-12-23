// 用 Xray-core 对每个 TCP 可达候选做真实代理探测：
// 启动单节点 socks 入站 -> curl 经 socks5 请求 generate_204 -> 仅保留真正能代理流量的节点。
import { execFile, spawn } from "node:child_process";
import { appendFileSync, existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { uriToOutbound } from "./xray-outbound.mjs";

const execFileAsync = promisify(execFile);

const XRAY_BIN = process.env.XRAY_BIN || "/tmp/xray/xray";
const TEST_URL = process.env.PROXY_TEST_URL || "https://www.gstatic.com/generate_204";
const PROBE_CONCURRENCY = Number(process.env.PROXY_PROBE_CONCURRENCY || 8);
const MAX_PROXY_PROBE_NODES = Number(process.env.MAX_PROXY_PROBE_NODES || 300);
const CURL_TIMEOUT_MS = 4_000;
const PORT_BASE = 20_000;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function waitForPort(port, timeoutMs = 8_000) {
  const deadline = Date.now() + timeoutMs;
  return new Promise((resolve) => {
    const attempt = () => {
      const socket = net.createConnection({ host: "127.0.0.1", port });
      let done = false;
      const finish = (ok) => {
        if (done) return;
        done = true;
        socket.destroy();
        if (ok || Date.now() >= deadline) resolve(ok);
        else setTimeout(attempt, 50);
      };
      socket.setTimeout(200);
      socket.once("connect", () => finish(true));
      socket.once("timeout", () => finish(false));
      socket.once("error", () => finish(false));
    };
    attempt();
  });
}

async function testOne(outbound, port, configPath) {
  const config = {
    log: { loglevel: "warning" },
    inbounds: [{
      listen: "127.0.0.1",
      port,
      protocol: "socks",
      settings: { udp: false, auth: "noauth" },
    }],
    outbounds: [outbound, { protocol: "freedom", tag: "direct" }],
  };
  writeFileSync(configPath, JSON.stringify(config));

  const proc = spawn(XRAY_BIN, ["run", "-c", configPath], { stdio: ["ignore", "pipe", "pipe"] });
  let exited = false;
  let stderr = "";
  let output = "";
  proc.stdout?.on("data", (chunk) => { output = (output + chunk.toString()).slice(-300); });
  proc.stderr?.on("data", (chunk) => { stderr = (stderr + chunk.toString()).slice(-300); });
  proc.once("exit", () => { exited = true; });
  const detail = () => `out=${output.slice(0, 200)} err=${stderr.slice(0, 200)} code=${proc.exitCode} signal=${proc.signalCode}`;
  try {
    if (!(await waitForPort(port))) {
      if (exited) return { delay: null, reason: `xray exited: ${detail()}` };
      return { delay: null, reason: `xray port timeout (${detail()})` };
    }
    if (exited) return { delay: null, reason: `xray exited: ${detail()}` };
    const { stdout } = await execFileAsync(
      "curl",
      [
        "-sS",
        "-o", "/dev/null",
        "-w", "%{http_code} %{time_total}",
        "--max-time", String(CURL_TIMEOUT_MS / 1000),
        "--socks5-hostname", `127.0.0.1:${port}`,
        TEST_URL,
      ],
      { timeout: CURL_TIMEOUT_MS + 1_000 },
    );
    const [codeText, timeText] = String(stdout).trim().split(/\s+/);
    const code = Number(codeText);
    const seconds = Number(timeText);
    if (!Number.isFinite(code) || code < 200 || code >= 300 || !Number.isFinite(seconds)) {
      return { delay: null, reason: `http ${codeText || "?"}` };
    }
    return { delay: Math.max(1, Math.round(seconds * 1000)), reason: null };
  } catch (error) {
    const reason = error?.killed ? "curl timeout" : String(error?.message || "curl error").slice(0, 80);
    return { delay: null, reason };
  } finally {
    if (!exited) {
      proc.kill("SIGKILL");
      await sleep(30);
    }
  }
}

/**
 * @param {Array<{uri: string, server: string, server_port: number}>} nodes
 * @returns {Promise<Map<string, number>>} uri -> measured proxy latency in ms
 */
export async function proxyProbe(nodes) {
  if (!existsSync(XRAY_BIN)) {
    throw new Error(`Xray binary not found: ${XRAY_BIN}`);
  }
  const tempDir = mkdtempSync(path.join(os.tmpdir(), "svpn-proxy-probe-"));
  const supported = nodes
    .slice(0, MAX_PROXY_PROBE_NODES)
    .map((node) => ({ node, outbound: uriToOutbound(node.uri) }))
    .filter((item) => item.outbound !== null);

  // Startup self-test with a plain freedom outbound to verify the Xray binary works.
  const selfTestPort = PORT_BASE;
  const selfTestConfig = path.join(tempDir, "self-test.json");
  writeFileSync(selfTestConfig, JSON.stringify({
    log: { loglevel: "warning" },
    inbounds: [{ listen: "127.0.0.1", port: selfTestPort, protocol: "socks", settings: { udp: false, auth: "noauth" } }],
    outbounds: [{ protocol: "freedom", tag: "direct" }],
  }));
  const selfProc = spawn(XRAY_BIN, ["run", "-c", selfTestConfig], { stdio: ["ignore", "ignore", "pipe"] });
  let selfStderr = "";
  let selfExited = false;
  selfProc.stderr?.on("data", (chunk) => { selfStderr = (selfStderr + chunk.toString()).slice(-300); });
  selfProc.once("exit", () => { selfExited = true; });
  const selfReady = !selfExited && await waitForPort(selfTestPort);
  selfProc.kill("SIGKILL");
  if (!selfReady) {
    rmSync(tempDir, { recursive: true, force: true });
    throw new Error(`Xray startup self-test failed (${selfStderr.slice(0, 200) || "port timeout"})`);
  }
  // 单独前台运行首个节点配置 2.5 秒，捕获 Xray 即时错误输出用于诊断
  let sampleRun = null;
  if (supported.length > 0) {
    const sampleConfig = path.join(tempDir, "sample.json");
    const { outbound } = supported[0];
    writeFileSync(sampleConfig, JSON.stringify({
      log: { loglevel: "warning" },
      inbounds: [{ listen: "127.0.0.1", port: PORT_BASE, protocol: "socks", settings: { udp: false, auth: "noauth" } }],
      outbounds: [outbound, { protocol: "freedom", tag: "direct" }],
    }));
    try {
      const { stdout, stderr } = await execFileAsync(XRAY_BIN, ["run", "-c", sampleConfig], { timeout: 2_500 });
      sampleRun = { stdout: stdout.slice(0, 300), stderr: stderr.slice(0, 300) };
    } catch (error) {
      sampleRun = {
        stdout: String(error?.stdout || "").slice(0, 300),
        stderr: String(error?.stderr || "").slice(0, 300),
        killed: Boolean(error?.killed),
        code: error?.code,
      };
    }
  }

  const results = new Map();
  const reasons = new Map();
  const samples = [];
  let next = 0;
  let passed = 0;

  try {
    const workers = Array.from(
      { length: Math.min(PROBE_CONCURRENCY, supported.length) },
      async (_, workerIndex) => {
        const port = PORT_BASE + workerIndex;
        const configPath = path.join(tempDir, `xray-${workerIndex}.json`);
        while (true) {
          const index = next++;
          if (index >= supported.length) break;
          const { node, outbound } = supported[index];
          const { delay, reason } = await testOne(outbound, port, configPath);
          if (delay !== null) {
            results.set(node.uri, delay);
            passed += 1;
          } else if (reason) {
            const key = reason.split(":")[0];
            reasons.set(key, (reasons.get(key) || 0) + 1);
            if (samples.length < 3) samples.push(`${key}: ${reason}`);
          }
        }
      },
    );
    await Promise.all(workers);
  } finally {
    rmSync(tempDir, { recursive: true, force: true });
  }
  const lines = [
    `真实代理探测通过 ${passed}/${supported.length} 个节点（总计 ${nodes.length} 个 TCP 可达）`,
    `失败原因统计: ${JSON.stringify(Object.fromEntries(reasons))}`,
    `失败样例: ${JSON.stringify(samples)}`,
  ];
  for (const line of lines) {
    console.log(line);
    if (process.env.GITHUB_STEP_SUMMARY) {
      try { appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${line}\n`); } catch {}
    }
  }
  try {
    writeFileSync("probe-report.json", JSON.stringify({
      time: new Date().toISOString(),
      passed,
      supported: supported.length,
      totalTcp: nodes.length,
      reasons: Object.fromEntries(reasons),
      samples,
      firstConfig: supported[0]?.outbound,
      sampleRun,
      selfTestPort: PORT_BASE,
    }, null, 2) + "\n");
  } catch {}
  return results;
}
