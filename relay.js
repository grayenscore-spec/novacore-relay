// NovaCore emote relay - passes emote messages between friends in the same "room".
//
// Needs only Node.js (18 or newer), no packages. Run it with:   node relay.js
// It listens on the PORT environment variable (hosting sites set this), or 8080.
//
// Clients connect over WebSocket and send one-line JSON messages. The first must be
//   {"t":"hello","room":"<secret word>","name":"<player name>"}
// After that, every message a client sends is passed on to everyone else in its room.
// Nothing is stored; a room exists only while someone is connected to it.
"use strict";
const http = require("http");
const crypto = require("crypto");

const PORT = process.env.PORT || 8080;
const MAX_MSG = 2048;              // emote messages are ~100 bytes
const rooms = new Map();           // room -> Set of sockets

const server = http.createServer((req, res) => {
  // a plain web page, so hosting sites' health checks (and you) can see it's running
  let n = 0;
  for (const s of rooms.values()) n += s.size;
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end(`NovaCore emote relay is running. ${n} connected.\n`);
});

server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key || (req.headers.upgrade || "").toLowerCase() !== "websocket") { socket.destroy(); return; }
  const accept = crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
               `Sec-WebSocket-Accept: ${accept}\r\n\r\n`);
  socket.setNoDelay(true);
  socket.room = null;
  let buf = Buffer.alloc(0);

  socket.on("data", (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    for (;;) {
      if (buf.length < 2) return;
      const op = buf[0] & 0x0f, masked = (buf[1] & 0x80) !== 0;
      let len = buf[1] & 0x7f, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { socket.destroy(); return; }          // far too big for us
      if (len > MAX_MSG) { socket.destroy(); return; }
      const need = off + (masked ? 4 : 0) + len;
      if (buf.length < need) return;
      let payload = buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) {
        const m = buf.subarray(off, off + 4);
        payload = Buffer.from(payload.map((b, i) => b ^ m[i & 3]));
      }
      buf = buf.subarray(need);
      if (op === 0x8) { leave(socket); socket.end(frame(Buffer.alloc(0), 0x8)); return; }   // close
      if (op === 0x9) { socket.write(frame(payload, 0xA)); continue; }                     // ping -> pong
      if (op === 0x1 || op === 0x2) onMessage(socket, payload.toString("utf8"));
    }
  });
  socket.on("close", () => leave(socket));
  socket.on("error", () => leave(socket));
});

function frame(data, op = 0x1) {
  const head = data.length < 126 ? Buffer.from([0x80 | op, data.length])
                                 : Buffer.from([0x80 | op, 126, data.length >> 8, data.length & 0xff]);
  return Buffer.concat([head, data]);
}

function onMessage(socket, text) {
  let msg;
  try { msg = JSON.parse(text); } catch { return; }
  if (!msg || typeof msg !== "object") return;
  if (msg.t === "hello") {
    const room = String(msg.room || "").slice(0, 64);
    if (!room) return;
    leave(socket);
    socket.room = room;
    socket.name = String(msg.name || "").slice(0, 32);
    if (!rooms.has(room)) rooms.set(room, new Set());
    rooms.get(room).add(socket);
    console.log(`${socket.name || "someone"} joined a room (${rooms.get(room).size} in it)`);
    return;
  }
  if (msg.t === "ping" || !socket.room) return;
  const out = frame(Buffer.from(text, "utf8"));
  for (const other of rooms.get(socket.room) || []) if (other !== socket && !other.destroyed) other.write(out);
}

function leave(socket) {
  if (!socket.room) return;
  const set = rooms.get(socket.room);
  if (set) { set.delete(socket); if (set.size === 0) rooms.delete(socket.room); }
  socket.room = null;
}

server.listen(PORT, () => console.log(`NovaCore emote relay listening on port ${PORT}`));
