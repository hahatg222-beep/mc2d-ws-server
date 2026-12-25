"use strict";

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT) || 3000;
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

function genSeed() {
  return crypto.randomInt(1, 2147483647);
}

function genRoomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  for (let i = 0; i < 6; i += 1) {
    code += chars[Math.floor(Math.random() * chars.length)];
  }
  return code;
}

function isPlainObject(val) {
  return Boolean(val) && typeof val === "object" && !Array.isArray(val);
}

function normalizeSeed(val, fallbackSeed) {
  const n = Number(val);
  if (Number.isFinite(n) && n > 0) return Math.floor(n);
  if (Number.isFinite(fallbackSeed) && fallbackSeed > 0) return Math.floor(fallbackSeed);
  return genSeed();
}

function createDefaultRoomState(opts = {}, lockedSeed = null) {
  const src = isPlainObject(opts) ? opts : {};
  const dayNum = Number(src.day);
  const seed = lockedSeed !== null ? normalizeSeed(lockedSeed, src.seed) : normalizeSeed(src.seed, null);

  return {
    seed,
    day: Number.isFinite(dayNum) && dayNum > 0 ? Math.floor(dayNum) : 1,
    season: typeof src.season === "string" && src.season ? src.season : "spring",
    weather: typeof src.weather === "string" && src.weather ? src.weather : "clear",
    tileDeltas: isPlainObject(src.tileDeltas) ? { ...src.tileDeltas } : {},
    chests: isPlainObject(src.chests) ? { ...src.chests } : {},
    furnaces: isPlainObject(src.furnaces) ? { ...src.furnaces } : {},
    furnitureStates: isPlainObject(src.furnitureStates) ? { ...src.furnitureStates } : {},
    campfires: isPlainObject(src.campfires) ? { ...src.campfires } : {},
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
    seed: room.state.seed,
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
    playerId: info ? info.playerId : null,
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

    if (!isPlainObject(msg)) return;
    const type = String(msg.type || "");

    if (type === "ping") {
      if (ws.readyState === 1) {
        ws.send(JSON.stringify({ type: "pong" }));
      }
      return;
    }

    if (type === "create_room" || type === "join_room" || type === "rejoin_room") {
      if (currentRoom) {
        cleanupClient(currentRoom, ws);
      }

      let roomCode = String(msg.roomCode || "").trim().toUpperCase();
      if (!roomCode) {
        roomCode = type === "create_room" ? genRoomCode() : "DEFAULT";
      }

      if (!rooms.has(roomCode)) {
        const initOpts = isPlainObject(msg.roomState) ? msg.roomState : msg;
        const initSeed = normalizeSeed(initOpts.seed ?? msg.seed, null);
        rooms.set(roomCode, {
          hostId: null,
          clients: new Map(),
          state: createDefaultRoomState({ ...initOpts, seed: initSeed }, initSeed),
        });
      }

      const room = rooms.get(roomCode);
      const rawPlayerId = String(msg.playerId || "").trim();
      const playerId = rawPlayerId || genId();
      const name = String(msg.name || "Người chơi").trim().slice(0, 18) || "Người chơi";

      if (!room.hostId || type === "create_room") {
        room.hostId = playerId;
      }

      if (isPlainObject(msg.roomState)) {
        const lockedSeed = room.state.seed;
        room.state = createDefaultRoomState(
          {
            ...room.state,
            ...msg.roomState,
            seed: lockedSeed,
          },
          lockedSeed
        );
      }

      currentRoom = roomCode;
      room.clients.set(ws, { playerId, name });

      const isHost = room.hostId === playerId;
      const players = getRoomPlayers(room);
      const roomState = buildRoomState(room, players);

      if (ws.readyState === 1) {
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
      }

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
      const patch = isPlainObject(msg.roomState)
        ? msg.roomState
        : isPlainObject(msg.state)
          ? msg.state
          : msg;

      if (isPlainObject(patch)) {
        const lockedSeed = room.state.seed;
        room.state = createDefaultRoomState(
          {
            ...room.state,
            ...patch,
            seed: lockedSeed,
          },
          lockedSeed
        );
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
    }
  });

  ws.on("close", () => {
    cleanupClient(currentRoom, ws);
    currentRoom = null;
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
