// Servidor do "O Chão é Lava – Matemática"
// Sem dependências: só precisa do Node.js 16 ou mais novo.
//  - serve o jogo (index.html) na raiz
//  - mantém um WebSocket em que cada jogador publica a sua "presença" (posição, nome, skin...)
//    e recebe a dos outros. Todo mundo que entra neste servidor joga junto.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const MAX_CLIENTS = 300;      // jogadores ao mesmo tempo
const MAX_PER_IP = 20;        // conexões por IP
const MAX_PRESENCE = 3000;    // tamanho máximo (bytes) da presença de um jogador
const RATE = 80;              // mensagens por segundo por jogador (acima disso é ignorado)

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); res.end('ok'); return; }
  if (req.url === '/stats') { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ jogadores: clients.size })); return; }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
});

const clients = new Map();
const perIp = new Map();
let nextId = 1;

const ipOf = req => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();

function frame(str) {
  const b = Buffer.from(str);
  const n = b.length;
  let h;
  if (n < 126) h = Buffer.from([0x81, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, b]);
}
function send(c, obj) { if (!c.sock.destroyed) c.sock.write(frame(JSON.stringify(obj))); }
function bcast(obj, except) {
  const f = frame(JSON.stringify(obj));
  for (const c of clients.values()) if (c !== except && !c.sock.destroyed) c.sock.write(f);
}

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  const ip = ipOf(req);
  if (!key || clients.size >= MAX_CLIENTS || (perIp.get(ip) || 0) >= MAX_PER_IP) { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const id = 'p' + (nextId++).toString(36) + Math.random().toString(36).slice(2, 6);
  const c = { id, ip, sock, pres: {}, buf: Buffer.alloc(0), seen: Date.now(), tokens: RATE, last: Date.now() };
  clients.set(id, c);
  perIp.set(ip, (perIp.get(ip) || 0) + 1);
  const peers = {};
  for (const o of clients.values()) if (o !== c) peers[o.id] = o.pres;
  send(c, { t: 's', id, peers });
  bcast({ t: 'j', id }, c);
  sock.on('data', d => {
    try {
      c.buf = Buffer.concat([c.buf, d]);
      if (c.buf.length > 65536) { sock.destroy(); return; }
      parse(c);
    } catch (e) { sock.destroy(); }
  });
  let gone = false;
  const drop = () => {
    if (gone) return; gone = true;
    if (clients.delete(id)) bcast({ t: 'l', id });
    const n = (perIp.get(ip) || 1) - 1;
    if (n <= 0) perIp.delete(ip); else perIp.set(ip, n);
  };
  sock.on('close', drop); sock.on('error', drop); sock.on('end', drop);
});

function parse(c) {
  while (c.buf.length >= 2) {
    const b1 = c.buf[1], op = c.buf[0] & 15, masked = b1 & 128;
    let len = b1 & 127, off = 2;
    if (len === 126) { if (c.buf.length < 4) return; len = c.buf.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (c.buf.length < 10) return; len = Number(c.buf.readBigUInt64BE(2)); off = 10; }
    if (!masked || len > 16384) { c.sock.destroy(); return; }
    if (c.buf.length < off + 4 + len) return;
    const mask = c.buf.slice(off, off + 4);
    const data = Buffer.from(c.buf.slice(off + 4, off + 4 + len));
    for (let i = 0; i < len; i++) data[i] ^= mask[i & 3];
    c.buf = c.buf.slice(off + 4 + len);
    c.seen = Date.now();
    if (op === 8) { c.sock.end(); return; }
    if (op === 9 && len < 126) { c.sock.write(Buffer.concat([Buffer.from([0x8a, len]), data])); continue; }
    if (op === 1) handle(c, data.toString());
  }
}

// aceita só valores simples (número, texto curto, booleano, objeto pequeno) e chaves curtas
function clean(v) {
  if (v === null || typeof v === 'boolean') return v;
  if (typeof v === 'number') return isFinite(v) ? v : undefined;
  if (typeof v === 'string') return v.slice(0, 60);
  if (typeof v === 'object' && !Array.isArray(v)) {
    const o = {};
    for (const k in v) { if (/^[a-z0-9_]{1,12}$/i.test(k)) { const x = clean(v[k]); if (x !== undefined && typeof x !== 'object') o[k] = x; } }
    return JSON.stringify(o).length <= 200 ? o : undefined;
  }
  return undefined;
}

function handle(c, s) {
  const now = Date.now();
  c.tokens = Math.min(RATE * 1.5, c.tokens + (now - c.last) / 1000 * RATE); c.last = now;
  if (c.tokens < 1) return;
  c.tokens -= 1;
  let m;
  try { m = JSON.parse(s); } catch (e) { return; }
  if (m.t !== 'p' || !m.d || typeof m.d !== 'object') return;
  const d = {};
  let n = 0;
  const next = Object.assign({}, c.pres);
  for (const k in m.d) {
    if (++n > 40) break;
    if (!/^[a-z0-9_]{1,12}$/i.test(k)) continue;
    const v = clean(m.d[k]);
    if (v === undefined) continue;
    if (v === null) delete next[k]; else next[k] = v;
    d[k] = v;
  }
  if (JSON.stringify(next).length > MAX_PRESENCE) return;
  c.pres = next;
  bcast({ t: 'u', id: c.id, p: d }, c);
}

// mantém a conexão viva em hospedagens que derrubam conexões ociosas e remove quem sumiu
setInterval(() => {
  const now = Date.now();
  for (const c of clients.values()) {
    if (c.sock.destroyed) continue;
    if (now - c.seen > 70000) { c.sock.destroy(); continue; }
    c.sock.write(Buffer.from([0x89, 0]));
  }
}, 20000);

server.listen(PORT, () => {
  console.log('Jogo rodando em http://localhost:' + PORT);
  const nets = require('os').networkInterfaces();
  for (const k in nets) for (const n of nets[k]) if (n.family === 'IPv4' && !n.internal) console.log('Na mesma rede Wi-Fi: http://' + n.address + ':' + PORT);
});
