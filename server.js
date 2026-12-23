const express = require('express');
const { WebSocketServer } = require('ws');
const app = express();
app.use(express.static('public'));
const server = app.listen(process.env.PORT || 3000);
const wss = new WebSocketServer({ server, maxPayload: 2048 });
let waiting = null;
let nextId = 1;
const send = (ws, data) => ws && ws.readyState === 1 && ws.send(JSON.stringify(data));

function unpair(ws) {
  if (waiting === ws) waiting = null;
  const p = ws.partner;
  if (!p) return;
  ws.partner = p.partner = null;
  send(p, { type: 'left' });
}

wss.on('connection', ws => {
  if (waiting && waiting.readyState === 1) {
    const p = waiting; waiting = null;
    ws.partner = p; p.partner = ws;
    ws.history = p.history = [];   // kept in memory only
    send(ws, { type: 'matched' }); send(p, { type: 'matched' });
  } else waiting = ws;

  ws.id = nextId++;
  let last = 0;
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || !ws.partner) return;
    if (m.type === 'report') {
      console.log('REPORT', new Date().toISOString(), JSON.stringify(ws.history));
      const p = ws.partner; unpair(ws); p.close(); send(ws, { type: 'left' });
    } else if (m.type === 'msg' && typeof m.text === 'string' && Date.now() - last > 500) {
      last = Date.now();
      const text = m.text.slice(0, 300);
      ws.history.push({ from: ws.id, text });
      if (ws.history.length > 30) ws.history.shift();
      send(ws.partner, { type: 'msg', text });
    }
  });
  ws.on('close', () => unpair(ws));
  ws.on('error', () => {});
});
