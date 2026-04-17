console.log("Service up:", process.env.REPLICA_ID);

const express = require("express");
const raft = require("./raft");

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3001;
const REPLICA_ID = process.env.REPLICA_ID;

// RPC
app.post("/request-vote", (req, res) => {
  res.json(raft.handleRequestVote(req.body));
});

app.post("/heartbeat", (req, res) => {
  res.json(raft.handleHeartbeat(req.body));
});

app.post("/append-entries", (req, res) => {
  res.json(raft.handleAppendEntries(req.body));
});

// 🔥 SYNC ROUTE
app.post("/sync-log", (req, res) => {
  raft.receiveSyncEntries(req.body.entries);
  res.json({ success: true });
});

// CLIENT
app.post("/stroke", async (req, res) => {
  try {
    await raft.appendStroke(req.body.stroke);
    res.json({ success: true });
  } catch (e) {
    res.status(403).json({ error: e.message });
  }
});

// STATUS
app.get("/status", (req, res) => {
  res.json(raft.getStatus());
});

// START
app.listen(PORT, () => {
  console.log(`Replica running on ${PORT}`);
  raft.init((stroke) => {
    const axios = require("axios");
    axios.post(`${process.env.GATEWAY_URL}/broadcast`, { stroke }).catch(() => {});
  });
});