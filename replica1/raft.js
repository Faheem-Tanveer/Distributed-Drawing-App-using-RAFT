const axios = require("axios");

const REPLICA_ID = process.env.REPLICA_ID;
const PEERS = process.env.PEERS ? process.env.PEERS.split(",") : [];

const HEARTBEAT_INTERVAL = 100;
const ELECTION_TIMEOUT_MIN = 1500;
const ELECTION_TIMEOUT_MAX = 3000;

// ─── State ───────────────────────────────────────────────────────────────────
let state = "follower";
let currentTerm = 0;
let votedFor = null;
let log = [];
let commitIndex = -1;
let leaderId = null;

let electionTimer = null;
let heartbeatTimer = null;

let onCommitCallback = null;

// ─── Helpers ─────────────────────────────────────────────────────────────────
function randomElectionTimeout() {
  return Math.floor(Math.random() * (ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN) + ELECTION_TIMEOUT_MIN);
}

function resetElectionTimer() {
  if (electionTimer) clearTimeout(electionTimer);
  electionTimer = setTimeout(startElection, randomElectionTimeout());
}

function stopElectionTimer() {
  if (electionTimer) clearTimeout(electionTimer);
}

function startHeartbeatTimer() {
  if (heartbeatTimer) clearInterval(heartbeatTimer);
  heartbeatTimer = setInterval(sendHeartbeats, HEARTBEAT_INTERVAL);
}

function stopHeartbeatTimer() {
  if (heartbeatTimer) clearInterval(heartbeatTimer);
}

function becomeFollower(term) {
  state = "follower";
  currentTerm = term;
  votedFor = null;
  stopHeartbeatTimer();
  resetElectionTimer();
}

async function becomeLeader() {
  state = "leader";
  leaderId = REPLICA_ID;
  stopElectionTimer();
  startHeartbeatTimer();
  notifyGatewayOfLeader();
}

// ─── Election ─────────────────────────────────────────────────────────────────
async function startElection() {
  state = "candidate";
  currentTerm++;
  votedFor = REPLICA_ID;
  let votes = 1;

  const voteRequests = PEERS.map(async (peer) => {
    try {
      const res = await axios.post(`${peer}/request-vote`, {
        term: currentTerm,
        candidateId: REPLICA_ID,
        lastLogIndex: log.length - 1,
        lastLogTerm: log.length > 0 ? log[log.length - 1].term : 0,
      });

      if (res.data.voteGranted) votes++;
      if (res.data.term > currentTerm) becomeFollower(res.data.term);
    } catch {}
  });

  await Promise.all(voteRequests);

  if (state === "candidate" && votes >= 2) {
    becomeLeader();
  } else {
    becomeFollower(currentTerm);
  }
}

// ─── Heartbeats ───────────────────────────────────────────────────────────────
async function sendHeartbeats() {
  PEERS.forEach(async (peer) => {
    try {
      const res = await axios.post(`${peer}/heartbeat`, {
        term: currentTerm,
        leaderId: REPLICA_ID,
      });

      if (res.data.logLength < commitIndex + 1) {
        syncPeer(peer, res.data.logLength);
      }
    } catch {}
  });
}

async function syncPeer(peer, fromIndex) {
    const missing = log.slice(fromIndex); // Send all entries from `fromIndex` onward
  
    if (missing.length === 0) return;
  
    try {
      await axios.post(`${peer}/sync-log`, { entries: missing });
    } catch (err) {
      console.error(`Failed to sync with peer ${peer}:`, err.message);
    }
  }

async function notifyGatewayOfLeader() {
  const gatewayUrl = process.env.GATEWAY_URL;
  if (!gatewayUrl) return;

  try {
    await axios.post(`${gatewayUrl}/leader`, {
      leaderId: REPLICA_ID,
      leaderUrl: `http://${REPLICA_ID}:${process.env.PORT}`,
    });
  } catch {}
}

// ─── Log Replication ──────────────────────────────────────────────────────────
async function appendStroke(stroke) {
  if (state !== "leader") throw new Error("Not the leader");

  const entry = { index: log.length, term: currentTerm, stroke };
  log.push(entry);

  let acks = 1;

  const requests = PEERS.map(async (peer) => {
    try {
      const res = await axios.post(`${peer}/append-entries`, {
        term: currentTerm,
        leaderId: REPLICA_ID,
        entry,
        prevLogIndex: entry.index - 1,
        leaderCommit: commitIndex,
      });

      if (res.data.success) acks++;
    } catch {}
  });

  await Promise.all(requests);

  const majority = Math.floor((PEERS.length + 1) / 2) + 1;

  if (acks >= majority) {
    commitIndex = entry.index;
    if (onCommitCallback) onCommitCallback(entry.stroke);
  }

  return true; // keep UI responsive
}

// ─── Sync Receiver ────────────────────────────────────────────────────────────
function receiveSyncEntries(entries) {
    entries.forEach(entry => {
      const existingEntry = log.find(e => e.index === entry.index);
      if (!existingEntry || existingEntry.term !== entry.term) {
        log[entry.index] = entry; // Ensure entries are placed at the correct index
        commitIndex = Math.max(commitIndex, entry.index);
      }
    });
  }

// ─── RPC Handlers ────────────────────────────────────────────────────────────
function handleRequestVote({ term, candidateId, lastLogIndex, lastLogTerm }) {
  if (term > currentTerm) becomeFollower(term);

  const voteGranted =
    term >= currentTerm &&
    (votedFor === null || votedFor === candidateId);

  if (voteGranted) {
    votedFor = candidateId;
    resetElectionTimer();
  }

  return { term: currentTerm, voteGranted };
}

function handleHeartbeat({ term, leaderId: incomingLeader }) {
  if (term >= currentTerm) {
    if (term > currentTerm) becomeFollower(term);
    leaderId = incomingLeader;
    resetElectionTimer();
  }
  return { success: true, logLength: log.length };
}

function handleAppendEntries({ term, leaderId: incomingLeader, entry }) {
  if (term < currentTerm) return { success: false };

  leaderId = incomingLeader;
  resetElectionTimer();

  log.push(entry);
  return { success: true };
}

// ─── Getters ──────────────────────────────────────────────────────────────────
function getStatus() {
  return { state, currentTerm, leaderId, logLength: log.length, commitIndex };
}

// ─── Init ─────────────────────────────────────────────────────────────────────
function init(cb) {
  onCommitCallback = cb;
  resetElectionTimer();
}

module.exports = {
  init,
  appendStroke,
  handleRequestVote,
  handleHeartbeat,
  handleAppendEntries,
  receiveSyncEntries,
  getStatus,
};