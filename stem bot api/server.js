/*
  STEM Bot V1 - cloud relay
  - API only: the website is hosted separately (Netlify) and calls this server
  - POST /login            operator password -> session token
  - WS   /ui?session=...   website <-> server (commands in, telemetry out)
  - WS   /robot?token=...  ESP32 <-> server   (commands out, telemetry + JPEG frames in)
  - GET  /stream?session=  MJPEG stream of the latest robot frames

  Environment variables (required):
    ROBOT_TOKEN         long random string, also put in the ESP32 sketch
    OPERATOR_PASSWORD   password for the website login
    FRONTEND_ORIGIN     your Netlify site, e.g. https://your-site.netlify.app
                        (comma-separate several; no trailing slash)
*/
const express = require('express');
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const ROBOT_TOKEN = process.env.ROBOT_TOKEN;
const OPERATOR_PASSWORD = process.env.OPERATOR_PASSWORD;
if (!ROBOT_TOKEN || !OPERATOR_PASSWORD) {
  console.error('Set ROBOT_TOKEN and OPERATOR_PASSWORD environment variables.');
  process.exit(1);
}

const ORIGINS = (process.env.FRONTEND_ORIGIN || '').split(',').map(x => x.trim()).filter(Boolean);
if (!ORIGINS.length) console.warn('WARNING: FRONTEND_ORIGIN is not set - browsers will block the website from calling this API.');

const SESSION_MS = 8 * 3600 * 1000;
const UI_IDLE_STOP_MS = 3000;      // no website activity for this long -> tell robot to stop

const app = express();
app.set('trust proxy', 1);
app.use(express.json({ limit: '1kb' }));

// CORS: only your Netlify site may call the API from a browser
app.use((req, res, next) => {
  const o = req.headers.origin;
  if (o && ORIGINS.includes(o)) {
    res.setHeader('Access-Control-Allow-Origin', o);
    res.setHeader('Vary', 'Origin');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  }
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

app.get('/', (req, res) => res.type('text').send('STEM Bot API running'));

const sessions = new Map();        // token -> expiry (ms)
const fails = new Map();           // ip -> { n, until }

function safeEq(a, b) {
  const A = Buffer.from(String(a)), B = Buffer.from(String(b));
  return A.length === B.length && crypto.timingSafeEqual(A, B);
}
function validSession(t) {
  const e = sessions.get(t);
  if (!e) return false;
  if (e < Date.now()) { sessions.delete(t); return false; }
  return true;
}

app.get('/health', (req, res) => res.json({ ok: true, robot: !!robot }));

app.post('/login', (req, res) => {
  const ip = req.ip;
  const f = fails.get(ip) || { n: 0, until: 0 };
  if (Date.now() < f.until) return res.status(429).json({ error: 'Too many attempts, wait a minute' });
  const pw = String((req.body || {}).password || '');
  if (safeEq(pw, OPERATOR_PASSWORD)) {
    fails.delete(ip);
    const token = crypto.randomBytes(24).toString('hex');
    sessions.set(token, Date.now() + SESSION_MS);
    return res.json({ token });
  }
  f.n++;
  if (f.n >= 5) { f.until = Date.now() + 60000; f.n = 0; }
  fails.set(ip, f);
  res.status(401).json({ error: 'Wrong password' });
});

// ---------------------------------------------------------------- state
let robot = null;                  // the ESP32 socket
const uis = new Set();             // website sockets
const viewers = new Set();         // open /stream responses
let lastFrame = null;
let lastUi = Date.now();
let stopSent = false;

function broadcastUi(text) {
  for (const ws of uis) if (ws.readyState === 1) ws.send(text);
}
function sendViewerState() {
  if (robot && robot.readyState === 1) robot.send(viewers.size > 0 ? 'V,1' : 'V,0');
}
function partHeader(len) {
  return `--frame\r\nContent-Type: image/jpeg\r\nContent-Length: ${len}\r\n\r\n`;
}
function onFrame(buf) {
  lastFrame = Buffer.from(buf);
  for (const res of viewers) {
    if (res.writableLength > 512 * 1024) continue;       // slow viewer: drop frame
    res.write(partHeader(lastFrame.length));
    res.write(lastFrame);
    res.write('\r\n');
  }
}

app.get('/stream', (req, res) => {
  if (!validSession(String(req.query.session || ''))) return res.status(401).end();
  res.writeHead(200, {
    'Content-Type': 'multipart/x-mixed-replace; boundary=frame',
    'Cache-Control': 'no-store',
    Connection: 'keep-alive'
  });
  viewers.add(res);
  sendViewerState();
  if (lastFrame) {
    res.write(partHeader(lastFrame.length));
    res.write(lastFrame);
    res.write('\r\n');
  }
  req.on('close', () => { viewers.delete(res); sendViewerState(); });
});

// ---------------------------------------------------------------- websockets
const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true, maxPayload: 256 * 1024 });

server.on('upgrade', (req, socket, head) => {
  let ok = false, role = '';
  try {
    const u = new URL(req.url, 'http://localhost');
    role = u.pathname.slice(1);
    if (role === 'robot') ok = safeEq(u.searchParams.get('token') || '', ROBOT_TOKEN);
    else if (role === 'ui') {
      const origin = req.headers.origin;
      ok = validSession(u.searchParams.get('session') || '') && (!ORIGINS.length || (origin && ORIGINS.includes(origin)));
    }
  } catch (e) { ok = false; }
  if (!ok) {
    socket.write('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    ws.role = role;
    wss.emit('connection', ws, req);
  });
});

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  if (ws.role === 'robot') {
    if (robot && robot !== ws) robot.terminate();
    robot = ws;
    console.log('robot connected');
    broadcastUi(JSON.stringify({ robot: 1 }));
    sendViewerState();
    ws.on('message', (data, isBinary) => {
      if (isBinary) onFrame(data);
      else broadcastUi(data.toString());
    });
    ws.on('close', () => {
      if (robot === ws) {
        robot = null;
        console.log('robot disconnected');
        broadcastUi(JSON.stringify({ offline: 1 }));
      }
    });
  } else {
    uis.add(ws);
    lastUi = Date.now();
    ws.send(JSON.stringify({ robot: robot ? 1 : 0 }));
    ws.on('message', (data) => {
      lastUi = Date.now();
      const s = data.toString();
      if (s.length < 40 && /^[DMFSK]/.test(s) && robot && robot.readyState === 1) robot.send(s);
    });
    ws.on('close', () => uis.delete(ws));
  }
});

// Safety: if nobody is operating the website, tell the robot to stop (once)
setInterval(() => {
  const idle = Date.now() - lastUi > UI_IDLE_STOP_MS;
  if (idle && !stopSent && robot && robot.readyState === 1) {
    robot.send('S');
    stopSent = true;
  }
  if (!idle) stopSent = false;
}, 1000);

// Drop dead connections
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 20000);

server.listen(PORT, () => console.log('STEM Bot relay listening on ' + PORT));
