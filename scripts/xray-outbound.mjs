// 将常见分享链接转换为 Xray 出站 JSON，用于 GitHub Actions 真实代理探测。
// 仅覆盖 Xray-core 原生支持的协议；不支持的协议返回 null，不会进入发布列表。

function decodeBase64Url(text) {
  return Buffer.from(text.replace(/-/g, "+").replace(/_/g, "/"), "base64").toString("utf8");
}

function isTrue(value) {
  const v = String(value || "").toLowerCase();
  return v === "1" || v === "true" || v === "yes";
}

function parseAuthority(uri) {
  const match = uri.match(/^([a-z0-9+.-]+):\/\/([^/?#]*)([^?#]*)(?:\?([^#]*))?(?:#(.*))?$/i);
  if (!match) return null;
  const scheme = match[1].toLowerCase();
  const authority = match[2];
  const at = authority.lastIndexOf("@");
  const userInfo = at >= 0 ? authority.slice(0, at) : "";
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
  if (!host || !Number.isInteger(port) || port < 1 || port > 65535) return null;
  return {
    scheme,
    userInfo,
    host,
    port,
    query: Object.fromEntries(new URLSearchParams(match[4] || "")),
    fragment: match[5] || "",
  };
}

function buildStream(q, extra = {}) {
  const network = String(q.type || extra.net || "tcp").toLowerCase();
  const stream = {
    network: network === "h2" ? "http" : network,
    security: "none",
  };

  if (network === "ws" || network === "httpupgrade" || network === "xhttp") {
    const path = q.path || extra.path || "/";
    const host = q.host || extra.host || "";
    if (network === "ws") {
      stream.wsSettings = { path };
      if (host) stream.wsSettings.headers = { Host: host };
    } else if (network === "httpupgrade") {
      stream.httpupgradeSettings = { path };
      if (host) stream.httpupgradeSettings.headers = { Host: host };
    } else {
      stream.xhttpSettings = { path };
      if (host) stream.xhttpSettings.host = host;
      if (q.mode) stream.xhttpSettings.mode = q.mode;
    }
  } else if (network === "grpc") {
    stream.grpcSettings = { serviceName: q.serviceName || "" };
  } else if (network === "kcp") {
    stream.kcpSettings = {
      mtu: 1350,
      tti: 50,
      uplinkCapacity: 5,
      downlinkCapacity: 20,
      congestion: false,
      readBufferSize: 1,
      writeBufferSize: 1,
      header: { type: q.headerType || "none", domain: q.host || "" },
    };
  } else if (network === "tcp" && String(q.headerType || "").toLowerCase() === "http") {
    stream.tcpSettings = {
      header: {
        type: "http",
        request: {
          path: q.path || "/",
          headers: { Host: q.host || extra.host || "" },
        },
      },
    };
  }

  const rawSecurity = String(q.security || extra.tls || "none").toLowerCase();
  const security = rawSecurity === "auto" ? (extra.tls ? "tls" : "none") : rawSecurity;
  if (security === "tls" || security === "reality") {
    const sni = q.sni || extra.sni || q.host || "";
    const fingerprint = q.fp || extra.fp || "";
    const alpn = q.alpn || extra.alpn || "";
    if (security === "reality") {
      stream.security = "reality";
      stream.realitySettings = {
        serverName: sni,
        fingerprint: fingerprint || "chrome",
        publicKey: q.pbk || "",
        shortId: q.sid || "",
        spiderX: q.spx || "",
      };
    } else {
      stream.security = "tls";
      stream.tlsSettings = {
        serverName: sni,
        allowInsecure: isTrue(q.allowInsecure || q.insecure),
      };
      if (alpn) stream.tlsSettings.alpn = alpn.split(",").map((s) => s.trim());
      if (fingerprint) stream.tlsSettings.utls = { enabled: true, fingerprint };
    }
  }
  return stream;
}

function buildVmess(uri) {
  let raw = uri.slice("vmess://".length).trim();
  if (raw.includes("://")) return null;
  let data;
  try {
    data = JSON.parse(Buffer.from(raw + "===", "base64").toString("utf8"));
  } catch {
    return null;
  }
  const port = Number(data.port);
  if (!data.add || !Number.isInteger(port) || port < 1 || port > 65535 || !data.id) return null;
  return {
    protocol: "vmess",
    settings: {
      vnext: [{
        address: data.add,
        port,
        users: [{
          id: data.id,
          alterId: Number(data.aid || 0),
          security: data.scy || "auto",
        }],
      }],
    },
    streamSettings: buildStream(
      {
        type: data.net,
        path: data.path,
        host: data.host,
        security: data.tls,
        sni: data.sni,
        alpn: data.alpn,
        fp: data.fp,
      },
      {},
    ),
  };
}

/** Returns an Xray outbound object for a share link, or null when unsupported. */
export function uriToOutbound(uri) {
  const raw = String(uri || "").trim();
  if (!raw.includes("://")) return null;
  const scheme = raw.slice(0, raw.indexOf("://")).toLowerCase();
  if (scheme === "vmess") return buildVmess(raw);

  const parsed = parseAuthority(raw);
  if (!parsed) return null;
  const { userInfo, host, port, query } = parsed;

  if (scheme === "vless") {
    const id = decodeURIComponent(userInfo);
    if (!id) return null;
    return {
      protocol: "vless",
      settings: {
        vnext: [{
          address: host,
          port,
          users: [{
            id,
            encryption: query.encryption || "none",
            flow: query.flow || "",
          }],
        }],
      },
      streamSettings: buildStream(query),
    };
  }

  if (scheme === "trojan") {
    const password = decodeURIComponent(userInfo);
    if (!password) return null;
    const q = { ...query };
    if (!q.security) q.security = "tls";
    if (!q.sni) q.sni = q.host || "";
    return {
      protocol: "trojan",
      settings: { servers: [{ address: host, port, password, level: 0 }] },
      streamSettings: buildStream(q),
    };
  }

  if (scheme === "ss") {
    let credentials = userInfo;
    try {
      credentials = decodeBase64Url(userInfo);
    } catch {
      // plain method:password
    }
    const sep = credentials.indexOf(":");
    if (sep <= 0) return null;
    const method = credentials.slice(0, sep);
    const password = credentials.slice(sep + 1);
    return {
      protocol: "shadowsocks",
      settings: { servers: [{ address: host, port, method, password, level: 0 }] },
      streamSettings: buildStream(query),
    };
  }

  if (scheme === "socks" || scheme === "socks4" || scheme === "socks5" || scheme === "http" || scheme === "https") {
    const users = [];
    if (userInfo) {
      const decoded = decodeURIComponent(userInfo);
      const sep = decoded.indexOf(":");
      if (sep > 0) users.push({ user: decoded.slice(0, sep), pass: decoded.slice(sep + 1) });
    }
    const outbound = {
      protocol: scheme.startsWith("http") ? "http" : "socks",
      settings: { servers: [{ address: host, port, users }] },
    };
    if (scheme === "https") {
      outbound.streamSettings = { security: "tls", tlsSettings: { serverName: host } };
    }
    return outbound;
  }

  return null;
}
