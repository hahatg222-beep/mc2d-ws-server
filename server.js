const http = require("http");
const crypto = require("crypto");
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

function genId() {
  return crypto.randomBytes(4).toString("hex");
}

function genRoomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  for (let i = 0; i < 6; i++) {
    code += chars[Math.floor(Math.random() * chars.length)];
  }
  return code;
}

function createDefaultRoomState(opts = {}) {
  return {
    day: Number.isFinite(Number(opts.day)) ? Number(opts.day) : 1,
    season: String(opts.season || "spring"),
    weather: String(opts.weather || "clear"),
    tileDeltas: opts.tileDeltas && typeof opts.tileDeltas === "object" ? opts.tileDeltas : {},
    chests: opts.chests && typeof opts.chests === "object" ? opts.chests : {},
    furnaces: opts.furnaces && typeof opts.furnaces === "object" ? opts.furnaces : {},
    furnitureStates:
      opts.furnitureStates && typeof opts.furnitureStates === "object"
        ? opts.furnitureStates
        : {},
    campfires: opts.campfires && typeof opts.campfires === "object" ? opts.campfires : {},
    peers: [],
  };
}

function getRoomPlayers(room) {
  return Array.from(room.clients.values()).map((c) => ({
    id: c.playerId,
    playerId: c.playerId,
    name: c.name,
    isHost: c.playerId === room.hostId,
  }));
}

function buildRoomState(room, players) {
  return {
    ...room.state,
    peers: players.map((p) => ({
      id: p.playerId,
      playerId: p.playerId,
      name: p.name,
      isHost: p.isHost,
    })),
  };
}

function broadcast(room, payload, excludeWs = null) {
  const data = typeof payload === "string" ? payload : JSON.stringify(payload);
  for (const ws of room.clients.keys()) {
    if (ws !== excludeWs && ws.readyState === 1) {
      ws.send(data);
    }
  }
}

function cleanupClient(roomCode, ws) {
  if (!roomCode) return;
  const room = rooms.get(roomCode);
  if (!room) return;
  const info = room.clients.get(ws);
  room.clients.delete(ws);

  if (room.clients.size === 0) {
    rooms.delete(roomCode);
    return;
  }

  if (info && room.hostId === info.playerId) {
    const next = room.clients.values().next().value;
    room.hostId = next ? next.playerId : null;
  }

  const players = getRoomPlayers(room);
  const roomState = buildRoomState(room, players);

  broadcast(room, {
    type: "player_left",
    playerId: info?.playerId,
    players,
    roomState,
  });
}

wss.on("connection", (ws) => {
  let currentRoom = null;

  ws.on("message", (buf) => {
    let msg;
    try {
      msg = JSON.parse(buf.toString());
    } catch {
      return;
    }

    const type = String(msg.type || "");

    if (type === "ping") {
      ws.send(JSON.stringify({ type: "pong" }));
      return;
    }

    if (type === "create_room" || type === "join_room" || type === "rejoin_room") {
      if (currentRoom) cleanupClient(currentRoom, ws);

      let roomCode = String(msg.roomCode || "").trim().toUpperCase();
      if (!roomCode) roomCode = type === "create_room" ? genRoomCode() : "DEFAULT";

      if (!rooms.has(roomCode)) {
        rooms.set(roomCode, {
          hostId: null,
          clients: new Map(),
          state: createDefaultRoomState(msg.roomState || msg),
        });
      }

      const room = rooms.get(roomCode);
      const playerId = String(msg.playerId || genId());
      const name = String(msg.name || "Người chơi").trim().slice(0, 18) || "Người chơi";

      if (!room.hostId || type === "create_room") {
        room.hostId = playerId;
      }

      if (msg.roomState && typeof msg.roomState === "object") {
        room.state = {
          ...room.state,
          ...msg.roomState,
        };
      }

      currentRoom = roomCode;
      room.clients.set(ws, { playerId, name });

      const isHost = room.hostId === playerId;
      const players = getRoomPlayers(room);
      const roomState = buildRoomState(room, players);

      ws.send(
        JSON.stringify({
          type: "room_joined",
          roomCode,
          playerId,
          isHost,
          rejoined: type === "rejoin_room",
          players,
          roomState,
        })
      );

      broadcast(
        room,
        {
          type: "player_joined",
          playerId,
          name,
          isHost,
          players,
          roomState,
        },
        ws
      );
      return;
    }

    if (type === "room_state_update" || type === "world_sync") {
      if (!currentRoom || !rooms.has(currentRoom)) return;
      const room = rooms.get(currentRoom);
      const patch = msg.roomState || msg.state || msg;
      if (patch && typeof patch === "object") {
        room.state = {
          ...room.state,
          day: Number.isFinite(Number(patch.day)) ? Number(patch.day) : room.state.day,
          season: patch.season || room.state.season,
          weather: patch.weather || room.state.weather,
          tileDeltas: patch.tileDeltas || room.state.tileDeltas,
          chests: patch.chests || room.state.chests,
          furnaces: patch.furnaces || room.state.furnaces,
          furnitureStates: patch.furnitureStates || room.state.furnitureStates,
          campfires: patch.campfires || room.state.campfires,
        };
      }
      const players = getRoomPlayers(room);
      broadcast(
        room,
        {
          type,
          roomCode: currentRoom,
          roomState: buildRoomState(room, players),
        },
        ws
      );
      return;
    }

    if (type === "leave_room") {
      cleanupClient(currentRoom, ws);
      currentRoom = null;
      return;
    }

    if (currentRoom && rooms.has(currentRoom)) {
      broadcast(rooms.get(currentRoom), buf.toString(), ws);
