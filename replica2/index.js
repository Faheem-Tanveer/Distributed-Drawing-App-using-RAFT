console.log("Service up:", process.env.REPLICA_ID);

const express = require("express");
const raft = require("./raft");

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3001;

// ─── RAFT RPC ────────────────────────────────────────────────────────────────
app.post("/request-vote", (req, res) => {
  res.json(raft.handleRequestVote(req.body));
});

app.post("/heartbeat", (req, res) => {
  res.json(raft.handleHeartbeat(req.body));
});

app.post("/append-entries", (req, res) => {
  res.json(raft.handleAppendEntries(req.body));
});

// ✅ IMPORTANT — sync route
app.post("/sync-log", (req, res) => {
  raft.receiveSyncEntries(req.body.entries);
  res.json({ success: true });
});

// ─── Client stroke ───────────────────────────────────────────────────────────
app.post("/stroke", async (req, res) => {
  try {
    await raft.appendStroke(req.body.stroke);
    res.json({ success: true });
  } catch (e) {
    res.status(403).json({ error: e.message });
  }
});

// ─── Status ──────────────────────────────────────────────────────────────────
app.get("/status", (req, res) => {
  res.json(raft.getStatus());
});

// ─── Start ───────────────────────────────────────────────────────────────────
app.listen(PORT, () => {
  console.log(`Replica running on ${PORT}`);

  raft.init((stroke) => {
    const axios = require("axios");
    const gatewayUrl = process.env.GATEWAY_URL;

    if (gatewayUrl) {
      axios.post(`${gatewayUrl}/broadcast`, { stroke }).catch(() => {});
    }
  });
});