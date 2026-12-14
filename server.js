const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const TEAMS = ["T1", "HLE", "GEN", "DK", "KT", "KRX", "BFX", "DNS", "BRO", "NS"];
const BAN_MS = 60 * 60 * 1000;
const REPORTS_TO_BAN = 3;

const html = fs.readFileSync(path.join(__dirname, "index.html"));
const server = http.createServer((req, res) => {
  if (req.url === "/healthz") { res.writeHead(200); return res.end("ok"); }
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache" });
  res.end(html);
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });

let nextId = 1;
const clients = new Set();
let waiting = [];
const reportsByTarget = new Map(); // target ip -> Set(reporter ip)
const banned = new Map();          // ip -> until(ms)

const send = (c, o) => { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const clean = (s, n) => String(s ?? "").replace(/[\u0000-\u001f\u007f<>]/g, "").trim().slice(0, n);
const filter = s => s;
const ipOf = req => (req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();

function unqueue(c) { waiting = waiting.filter(w => w !== c); }

function endChat(c) {
  const p = c.partner;
  c.partner = null; c.ask = false; c.sent = false;
  if (p) { p.partner = null; p.ask = false; p.sent = false; send(p, { t: "ended" }); }
}

function pair(a, b) {
  a.partner = b; b.partner = a;
  const pub = x => ({ nick: x.info.nick, team: x.info.team, likes: x.info.likes, mine: x.info.mine });
  send(a, { t: "paired", partner: pub(b) });
  send(b, { t: "paired", partner: pub(a) });
}

function tryMatch(c) {
  if (!c.info || c.partner) return;
  const i = waiting.findIndex(w => w !== c && !c.blocked.has(w.id) && !w.blocked.has(c.id));
  if (i >= 0) { const [w] = waiting.splice(i, 1); unqueue(c); pair(c, w); }
  else if (!waiting.includes(c)) waiting.push(c);
}

function revealIfBoth(c) {
  const p = c.partner;
  if (!p || !(c.ask && p.ask)) return;
  for (const [x, y] of [[c, p], [p, c]]) {
    if (!x.sent) { x.sent = true; send(y, { t: "h", x: x.info.handle }); }
  }
}

wss.on("connection", (ws, req) => {
  const ip = ipOf(req);
  const same = [...clients].filter(c => c.ip === ip).length;
  if (same >= 5) return ws.close();
  const c = { ws, id: nextId++, ip, info: null, partner: null, ask: false, sent: false, blocked: new Set(), last: 0, alive: true };
  clients.add(c);
  ws.on("pong", () => { c.alive = true; });

  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.t !== "string") return;

    if (m.t === "join") {
      if ((banned.get(ip) || 0) > Date.now()) return send(c, { t: "banned" });
      const team = TEAMS.includes(m.team) ? m.team : null;
      const nick = clean(m.nick, 12);
      if (!team || !nick) return;
      const h = clean(m.handle, 16).replace(/^@/, "");
      c.info = {
        nick, team,
        likes: (Array.isArray(m.likes) ? m.likes : []).filter(x => TEAMS.includes(x)).slice(0, 10),
        mine: filter(clean(m.mine, 60)),
        handle: /^[A-Za-z0-9_]{1,15}$/.test(h) ? h : ""
      };
      endChat(c); unqueue(c); tryMatch(c);
    } else if (m.t === "msg") {
      if (!c.partner) return;
      const now = Date.now();
      if (now - c.last < 400) return;
      c.last = now;
      const x = filter(clean(m.x, 200));
      if (x) send(c.partner, { t: "m", x });
    } else if (m.t === "ask") {
      if (!c.partner) return;
      c.ask = true; send(c.partner, { t: "ask" }); revealIfBoth(c);
    } else if (m.t === "next") {
      endChat(c); unqueue(c); tryMatch(c);
    } else if (m.t === "report") {
      const p = c.partner;
      if (p) {
        c.blocked.add(p.id); p.blocked.add(c.id);
        const s = reportsByTarget.get(p.ip) || new Set();
        s.add(c.ip); reportsByTarget.set(p.ip, s);
        if (s.size >= REPORTS_TO_BAN) { banned.set(p.ip, Date.now() + BAN_MS); send(p, { t: "banned" }); p.ws.close(); }
      }
      endChat(c); unqueue(c); tryMatch(c);
    } else if (m.t === "cancel") {
      unqueue(c); endChat(c);
    }
  });

  ws.on("close", () => { clients.delete(c); unqueue(c); endChat(c); });
  ws.on("error", () => {});
});

setInterval(() => {
  for (const c of clients) {
    if (!c.alive) { c.ws.terminate(); continue; }
    c.alive = false; c.ws.ping();
  }
  const n = clients.size;
  for (const c of clients) send(c, { t: "online", n });
}, 10000);

server.listen(PORT, () => console.log("LCK 랜챗 서버 실행 중: " + PORT));
