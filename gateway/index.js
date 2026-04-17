console.log("Service up:", process.env.REPLICA_ID || "gateway");

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const axios = require("axios");

const app = express();
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = 8080;
const REPLICA_URLS = process.env.REPLICA_URLS
  ? process.env.REPLICA_URLS.split(",")
  : [];

// ─── State ────────────────────────────────────────────────────────────────────
let currentLeaderUrl = null;
let clients = new Set();

// ─── WebSocket Connections ────────────────────────────────────────────────────
wss.on("connection", (ws) => {
  clients.add(ws);
  console.log(`[Gateway] Client connected. Total: ${clients.size}`);

  ws.on("message", async (data) => {
    try {
      const { stroke } = JSON.parse(data);
      await forwardStrokeToLeader(stroke);
    } catch (e) {
      console.log("[Gateway] Error handling stroke:", e.message);
    }
  });

  ws.on("close", () => {
    clients.delete(ws);
    console.log(`[Gateway] Client disconnected. Total: ${clients.size}`);
  });
});

// ─── Forward Stroke to Leader (FIXED) ─────────────────────────────────────────
async function forwardStrokeToLeader(stroke) {
  if (!currentLeaderUrl) {
    await detectLeader();
  }

  if (!currentLeaderUrl) {
    console.log("[Gateway] No leader available, dropping stroke");
    return;
  }

  try {
    const res = await axios.post(
      `${currentLeaderUrl}/stroke`,
      { stroke },
      { timeout: 500 }
    );

    // 🔥 IMPORTANT: DO NOT THROW ERROR
    if (!res.data.success) {
      console.log("[Gateway] Minor issue, but continuing...");
    }

  } catch (e) {
    console.log("[Gateway] Leader unreachable, detecting new leader...");
    currentLeaderUrl = null;

    await detectLeader();

    if (currentLeaderUrl) {
      try {
        const retryRes = await axios.post(
          `${currentLeaderUrl}/stroke`,
          { stroke },
          { timeout: 500 }
        );

        if (!retryRes.data.success) {
          console.log("[Gateway] Retry had minor issue, continuing...");
        }

      } catch (err) {
        console.log("[Gateway] Retry also failed, skipping stroke");
      }
    }
  }
}

// ─── Leader Detection ─────────────────────────────────────────────────────────
async function detectLeader() {
  for (const url of REPLICA_URLS) {
    try {
      const res = await axios.get(`${url}/status`, { timeout: 300 });
      if (res.data.state === "leader") {
        currentLeaderUrl = url;
        console.log(`[Gateway] Leader detected: ${url}`);
        return;
      }
    } catch (e) {
      // ignore dead replica
    }
  }
  console.log("[Gateway] No leader found yet, will retry on next stroke");
}

// ─── Routes ───────────────────────────────────────────────────────────────────

// Called by replicas when a new leader is elected
app.post("/leader", (req, res) => {
  const { leaderUrl } = req.body;
  currentLeaderUrl = leaderUrl;
  console.log(`[Gateway] Leader updated to: ${leaderUrl}`);
  res.json({ success: true });
});

// Called by leader when stroke is committed
app.post("/broadcast", (req, res) => {
  const { stroke } = req.body;
  broadcastToClients(stroke);
  res.json({ success: true });
});

// Health check
app.get("/status", (req, res) => {
  res.json({ currentLeaderUrl, connectedClients: clients.size });
});

// ─── Broadcast ────────────────────────────────────────────────────────────────
function broadcastToClients(stroke) {
  const message = JSON.stringify({ stroke });

  clients.forEach((ws) => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(message);
    }
  });

  console.log(`[Gateway] Broadcasted stroke to ${clients.size} clients`);
}

// ─── Startup ──────────────────────────────────────────────────────────────────
setTimeout(detectLeader, 2000);

server.listen(PORT, () => {
  console.log(`[Gateway] Listening on port ${PORT}`);
});