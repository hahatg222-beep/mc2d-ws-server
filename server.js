const http = require("http");
const { WebSocketServer } = require("ws");
const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  res.writeHead(200);
  res.end(req.url === "/health" ? "ok" : "ws server running");
});
const wss = new WebSocketServer({ server, path: "/ws" });
const rooms = new Map();
wss.on("connection", (ws) => {
  let room = null;
  ws.on("message", (buf) => {
    let msg;
    try { msg = JSON.parse(buf.toString()); } catch { return; }
    if (msg.type === "create_room" || msg.type === "join_room") {
      room = String(msg.roomCode || "DEFAULT").trim().toUpperCase();
      if (!rooms.has(room)) rooms.set(room, new Set());
      rooms.get(room).add(ws);
      ws.send(JSON.stringify({ type: "room_joined", roomCode: room }));
      return;
    }
    if (msg.type === "leave_room" && room) { rooms.get(room)?.delete(ws); room = null; return; }
    if (room) {
      for (const c of rooms.get(room) || []) {
        if (c !== ws && c.readyState === 1) c.send(buf.toString());
      }
    }
  });
  ws.on("close", () => { if (room) rooms.get(room)?.delete(ws); });
});
server.listen(PORT, "0.0.0.0", () => console.log("Listening on", PORT));
