const assert = require("assert");
const http = require("http");
const { WebSocket } = require("ws");
const { createChessRelayServer } = require("./server");

function nextJson(ws) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("Timed out waiting for WS message")), 4000);
    ws.once("message", (data) => {
      clearTimeout(timer);
      resolve(JSON.parse(data.toString("utf8")));
    });
  });
}

async function runTests() {
  const { server, wss } = createChessRelayServer(0);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = server.address().port;
  const wsUrl = `ws://127.0.0.1:${port}`;

  try {
    // 1. Verify /healthz endpoint required by Render.com
    const health = await new Promise((resolve, reject) => {
      http.get(`http://127.0.0.1:${port}/healthz`, (res) => {
        let body = "";
        res.on("data", (c) => (body += c));
        res.on("end", () => resolve({ status: res.statusCode, json: JSON.parse(body) }));
      }).on("error", reject);
    });
    assert.strictEqual(health.status, 200);
    assert.strictEqual(health.json.status, "ok");

    // 2. Host creates room & Guest joins
    const hostWs = new WebSocket(wsUrl);
    await new Promise((resolve) => hostWs.once("open", resolve));
    hostWs.send(
      JSON.stringify({
        type: "CREATE_ROOM",
        roomCode: "4829",
        hostName: "AoiHost",
        hostCharacterId: "character_01",
        arenaId: "FUTURISTIC_ARENA",
        hostColor: "WHITE"
      })
    );
    const created = await nextJson(hostWs);
    assert.strictEqual(created.type, "ROOM_CREATED");
    assert.strictEqual(created.roomCode, "4829");

    const guestWs = new WebSocket(wsUrl);
    await new Promise((resolve) => guestWs.once("open", resolve));
    const hostJoinedPromise = nextJson(hostWs);
    const guestWelcomePromise = nextJson(guestWs);

    guestWs.send(
      JSON.stringify({
        type: "JOIN_ROOM",
        roomCode: "4829",
        playerName: "VitaGuest",
        characterId: "character_02"
      })
    );

    const [hostJoined, guestWelcome] = await Promise.all([hostJoinedPromise, guestWelcomePromise]);
    assert.strictEqual(hostJoined.type, "GUEST_JOINED");
    assert.strictEqual(hostJoined.playerName, "VitaGuest");
    assert.strictEqual(guestWelcome.type, "WELCOME");
    assert.strictEqual(guestWelcome.arenaId, "FUTURISTIC_ARENA");
    assert.strictEqual(guestWelcome.guestColor, "BLACK");

    // 3. Exchange MOVE between Host and Guest
    const guestMovePromise = nextJson(guestWs);
    hostWs.send(JSON.stringify({ type: "MOVE", from: "e2", to: "e4", moveNumber: 1, fenAfter: "fen1" }));
    const moveOnGuest = await guestMovePromise;
    assert.strictEqual(moveOnGuest.from, "e2");
    assert.strictEqual(moveOnGuest.to, "e4");

    // 4. Exchange MUSIC_SYNC, CHAT_MESSAGE, and VOICE_CHUNK
    const guestMusicPromise = nextJson(guestWs);
    hostWs.send(
      JSON.stringify({
        type: "MUSIC_SYNC",
        sourceType: "YOUTUBE",
        trackId: "dQw4w9WgXcQ",
        title: "YT Track",
        action: "CHANGE",
        positionMs: 1200
      })
    );
    const musicOnGuest = await guestMusicPromise;
    assert.strictEqual(musicOnGuest.type, "MUSIC_SYNC");
    assert.strictEqual(musicOnGuest.trackId, "dQw4w9WgXcQ");

    const hostChatPromise = nextJson(hostWs);
    guestWs.send(JSON.stringify({ type: "CHAT_MESSAGE", senderName: "VitaGuest", message: "glhf!", sentAtEpochMs: 1000 }));
    const chatOnHost = await hostChatPromise;
    assert.strictEqual(chatOnHost.type, "CHAT_MESSAGE");
    assert.strictEqual(chatOnHost.message, "glhf!");

    const guestVoicePromise = nextJson(guestWs);
    hostWs.send(JSON.stringify({ type: "VOICE_CHUNK", senderName: "AoiHost", seq: 1, codec: "ADPCM_4", sampleRate: 16000, payloadBase64: "AAAA" }));
    const voiceOnGuest = await guestVoicePromise;
    assert.strictEqual(voiceOnGuest.type, "VOICE_CHUNK");
    assert.strictEqual(voiceOnGuest.seq, 1);

    // 5. Exchange RESIGN
    const hostResignPromise = nextJson(hostWs);
    guestWs.send(JSON.stringify({ type: "RESIGN", byColor: "BLACK" }));
    const resignOnHost = await hostResignPromise;
    assert.strictEqual(resignOnHost.type, "RESIGN");
    assert.strictEqual(resignOnHost.byColor, "BLACK");

    hostWs.close();
    guestWs.close();
    console.log("ALL RENDER SERVER TESTS PASSED!");
  } finally {
    wss.close();
    server.close();
  }
}

runTests().catch((err) => {
  console.error(err);
  process.exit(1);
});
