const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const rooms = new Map();

const server = http.createServer((req, res) => {
  const pathname = (req.url || "/").split("?")[0];
  if (pathname === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("ok");
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("ws server running");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const pathname = (req.url || "/").split("?")[0];
  if (pathname !== "/ws") {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req);
  });
});

function cleanupRoom(roomCode, ws) {
  if (!roomCode) return;
  const set = rooms.get(roomCode);
  if (!set) return;
  set.delete(ws);
  if (set.size === 0) rooms.delete(roomCode);
}

wss.on("connection", (ws) => {
  let room = null;

  ws.on("message", (buf) => {
    let msg;
    try {
      msg = JSON.parse(buf.toString());
    } catch {
      return;
    }

    if (msg.type === "create_room" || msg.type === "join_room") {
      cleanupRoom(room, ws);
      room = String(msg.roomCode || "DEFAULT").trim().toUpperCase();
      if (!rooms.has(room)) rooms.set(room, new Set());
      rooms.get(room).add(ws);
      ws.send(JSON.stringify({ type: "room_joined", roomCode: room }));
      return;
    }

    if (msg.type === "leave_room") {
      cleanupRoom(room, ws);
      room = null;
      return;
    }

    if (room) {
      const peers = rooms.get(room);
      if (!peers) return;
      for (const client of peers) {
        if (client !== ws && client.readyState === 1) {
          client.send(buf.toString());
        }
      }
    }
  });

  ws.on("close", () => {
    cleanupRoom(room, ws);
    room = null;
  });

  ws.on("error", (err) => {
    console.error("ws client error:", err.message);
  });
});

wss.on("error", (err) => {
  console.error("wss error:", err.message);
});

server.on("error", (err) => {
  console.error("http server error:", err.message);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("Listening on", PORT);
});
