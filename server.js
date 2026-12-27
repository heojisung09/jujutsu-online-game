// 오락실 카드 배틀 서버: index.html 제공 + 비밀번호 방 중계 (외부 패키지 없음)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const PAGE = path.join(__dirname, 'index.html');
const rooms = new Map();   // 비밀번호 → 방
const tokens = new Map();  // 접속 토큰 → {room, seat}

const send = (res, e) => res.write(`id: ${e.n}\ndata: ${JSON.stringify(e)}\n\n`);
function push(room, seat, m) {
  const e = { n: room.log.length + 1, seat, seed: crypto.randomInt(2 ** 31), m };
  room.log.push(e);
  room.streams.forEach(res => res && send(res, e));
}
const status = room => room.streams.forEach((res, i) =>
  res && res.write(`event: peer\ndata: ${room.streams[1 - i] ? 1 : 0}\n\n`));
function destroy(room) {
  rooms.delete(room.pw);
  room.tokens.forEach(t => tokens.delete(t));
  room.streams.forEach(res => res && res.end());
}
function reply(res, code, body) {
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(body));
}
function body(req, res, fn) {
  let s = '';
  req.on('data', d => { s += d; if (s.length > 2000) req.destroy(); });
  req.on('end', () => {
    let b;
    try { b = JSON.parse(s); } catch { return reply(res, 400, {}); }
    if (!b || typeof b !== 'object') return reply(res, 400, {});
    fn(b);
  });
}

http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    return fs.createReadStream(PAGE).pipe(res);
  }
  if (req.method === 'POST' && url.pathname === '/join') return body(req, res, b => {
    const pw = String(b.pw || '').trim();
    if (pw.length < 4 || pw.length > 20) return reply(res, 400, { error: '비밀번호는 4~20자로 입력하세요' });
    let room = rooms.get(pw);
    if (room && room.tokens.length >= 2) return reply(res, 409, { error: '이미 두 명이 들어간 방이에요' });
    if (!room) rooms.set(pw, room = { pw, tokens: [], streams: [null, null], log: [], seen: Date.now() });
    const token = crypto.randomUUID(), seat = room.tokens.push(token) - 1;
    tokens.set(token, { room, seat });
    if (seat === 1) push(room, 0, { t: 'start' });
    reply(res, 200, { token, seat });
  });
  if (req.method === 'GET' && url.pathname === '/events') {
    const me = tokens.get(url.searchParams.get('token'));
    if (!me) return reply(res, 404, {});
    const { room, seat } = me;
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no' });
    res.write('retry: 2000\n\n');
    if (room.streams[seat]) room.streams[seat].end();
    room.streams[seat] = res;
    // 끊겼다 다시 붙으면 놓친 행동만 다시 보냄
    const last = Number(req.headers['last-event-id']) || 0;
    room.log.slice(last).forEach(e => send(res, e));
    status(room);
    req.on('close', () => { if (room.streams[seat] === res) { room.streams[seat] = null; status(room); } });
    return;
  }
  if (req.method === 'POST' && (url.pathname === '/act' || url.pathname === '/leave')) return body(req, res, b => {
    const me = tokens.get(b.token);
    if (!me) return reply(res, 404, {});
    if (url.pathname === '/leave') {
      push(me.room, me.seat, { t: 'left' });
      destroy(me.room);
    } else {
      if (!b.m || typeof b.m.t !== 'string' || b.m.t === 'left') return reply(res, 400, {});
      me.room.seen = Date.now();
      push(me.room, me.seat, b.m);
    }
    reply(res, 200, {});
  });
  res.writeHead(404); res.end();
}).listen(PORT, () => console.log(`listening on ${PORT}`));

// 연결 유지 신호, 아무도 없는 방은 10분 뒤 삭제
setInterval(() => rooms.forEach(room => {
  if (room.streams.some(Boolean)) { room.seen = Date.now(); room.streams.forEach(r => r && r.write(': ping\n\n')); }
  else if (Date.now() - room.seen > 10 * 60 * 1000) destroy(room);
}), 20000);
