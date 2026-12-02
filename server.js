const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT) || 10000;
const INITIAL_FEN = "rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq - 0 1";

/**
 * Room registry keyed by uppercase roomCode.
 * Each room holds { code, hostWs, guestWs, hostName, hostCharacterId, arenaId, hostColor, guestColor, fen }
 */
const rooms = new Map();

function generateRoomCode() {
  for (let attempt = 0; attempt < 20; attempt++) {
    const code = String(Math.floor(1000 + Math.random() * 9000));
    if (!rooms.has(code)) return code;
  }
  return Math.random().toString(36).substring(2, 8).toUpperCase();
}

function safeSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function cleanupClientFromRoom(ws, reason) {
  const code = ws._roomCode;
  if (!code) return;
  const room = rooms.get(code);
  if (!room) return;

  if (room.hostWs === ws) {
    safeSend(room.guestWs, { type: "ERROR", reason: reason || "Host closed the room." });
    if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
      room.guestWs.close(4000, "Host disconnected");
    }
    rooms.delete(code);
  } else if (room.guestWs === ws) {
    room.guestWs = null;
    safeSend(room.hostWs, { type: "OPPONENT_DISCONNECTED", reason: reason || "Opponent disconnected" });
  }
  ws._roomCode = null;
}

function createChessRelayServer(listenPort = PORT) {
  const server = http.createServer((req, res) => {
    if (req.url === "/healthz" || req.url === "/") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          status: "ok",
          service: "3D Chess Arena WebSocket Relay",
          activeRooms: rooms.size,
          connectedClients: wss.clients.size
        })
      );
      return;
    }
    res.writeHead(404);
    res.end("Not found");
  });

  const wss = new WebSocketServer({ server });

  wss.on("connection", (ws) => {
    ws.isAlive = true;
    ws.on("pong", () => {
      ws.isAlive = true;
    });

    ws.on("message", (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString("utf8"));
      } catch {
        safeSend(ws, { type: "ERROR", reason: "Invalid JSON payload." });
        return;
      }

      switch (msg.type) {
        case "CREATE_ROOM": {
          cleanupClientFromRoom(ws, "Host switched rooms");
          const requested = String(msg.roomCode || "").trim().toUpperCase();
          const code = requested || generateRoomCode();
          if (rooms.has(code)) {
            safeSend(ws, { type: "ERROR", reason: `Room code '${code}' is already in use.` });
            return;
          }
          const hostColor = msg.hostColor === "BLACK" ? "BLACK" : "WHITE";
          const guestColor = hostColor === "WHITE" ? "BLACK" : "WHITE";
          const room = {
            code,
            hostWs: ws,
            guestWs: null,
            hostName: String(msg.hostName || "Host"),
            hostCharacterId: String(msg.hostCharacterId || "character_01"),
            arenaId: String(msg.arenaId || "MEDIEVAL_CASTLE"),
            hostColor,
            guestColor,
            fen: String(msg.fen || INITIAL_FEN),
            whiteTimeSec: Number(msg.whiteTimeSec || 0),
            blackTimeSec: Number(msg.blackTimeSec || 0),
            musicState: null
          };
          rooms.set(code, room);
          ws._roomCode = code;
          ws._role = "HOST";
          safeSend(ws, { type: "ROOM_CREATED", roomCode: code, hostColor });
          break;
        }

        case "JOIN_ROOM": {
          const code = String(msg.roomCode || "").trim().toUpperCase();
          const room = rooms.get(code);
          if (!room) {
            safeSend(ws, { type: "ERROR", reason: `Room '${code}' not found.` });
            return;
          }
          if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
            safeSend(ws, { type: "ERROR", reason: `Room '${code}' is already full.` });
            return;
          }
          room.guestWs = ws;
          ws._roomCode = code;
          ws._role = "GUEST";

          safeSend(ws, {
            type: "WELCOME",
            hostName: room.hostName,
            hostCharacterId: room.hostCharacterId,
            arenaId: room.arenaId,
            fen: room.fen,
            hostColor: room.hostColor,
            guestColor: room.guestColor,
            roomCode: room.code,
            whiteTimeSec: room.whiteTimeSec,
            blackTimeSec: room.blackTimeSec
          });

          safeSend(room.hostWs, {
            type: "GUEST_JOINED",
            playerName: String(msg.playerName || "Guest"),
            characterId: String(msg.characterId || "character_02")
          });
          if (room.musicState) {
            safeSend(ws, room.musicState);
          }
          break;
        }

        case "MOVE":
        case "STATE_SYNC":
        case "RESIGN":
        case "REMATCH_REQUEST":
        case "REMATCH_ACCEPT":
        case "MUSIC_SYNC":
        case "CHAT_MESSAGE":
        case "VOICE_CHUNK": {
          const code = ws._roomCode;
          const room = code ? rooms.get(code) : null;
          if (!room) {
            safeSend(ws, { type: "ERROR", reason: "You are not in an active room." });
            return;
          }
          if (msg.type === "MOVE" && msg.fenAfter) {
            room.fen = String(msg.fenAfter);
          } else if (msg.type === "STATE_SYNC" && msg.fen) {
            room.fen = String(msg.fen);
          } else if (msg.type === "REMATCH_ACCEPT") {
            room.fen = INITIAL_FEN;
            room.whiteTimeSec = 0;
            room.blackTimeSec = 0;
          } else if (msg.type === "MUSIC_SYNC") {
            room.musicState = msg;
          }
          const peer = ws === room.hostWs ? room.guestWs : room.hostWs;
          safeSend(peer, msg);
          break;
        }

        default:
          safeSend(ws, { type: "ERROR", reason: `Unsupported message type: ${msg.type}` });
      }
    });

    ws.on("close", () => {
      cleanupClientFromRoom(ws, "Opponent disconnected");
    });

    ws.on("error", () => {
      cleanupClientFromRoom(ws, "Connection error");
    });
  });

  // Heartbeat keepalive so Render proxy doesn't close idle connections
  const heartbeat = setInterval(() => {
    for (const client of wss.clients) {
      if (client.isAlive === false) {
        client.terminate();
        continue;
      }
      client.isAlive = false;
      client.ping();
    }
  }, 25000);

  wss.on("close", () => clearInterval(heartbeat));

  return { server, wss };
}

if (require.main === module) {
  const { server } = createChessRelayServer(PORT);
  server.listen(PORT, "0.0.0.0", () => {
    console.log(`3D Chess Arena WebSocket relay listening on port ${PORT}`);
  });
}

module.exports = { createChessRelayServer, rooms };
