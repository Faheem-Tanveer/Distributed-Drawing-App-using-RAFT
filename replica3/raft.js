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

// ─── Callbacks ────────────────────────────────────────────────────────────────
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
  console.log(`[${REPLICA_ID}] Becoming FOLLOWER (term ${term})`);
  state = "follower";
  currentTerm = term;
  votedFor = null;
  stopHeartbeatTimer();
  resetElectionTimer();
}

async function becomeLeader() {
  console.log(`[${REPLICA_ID}] Becoming LEADER (term ${currentTerm})`);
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

  console.log(`[${REPLICA_ID}] Starting ELECTION for term ${currentTerm}`);

  const voteRequests = PEERS.map(async (peer) => {
    try {
      const res = await axios.post(`${peer}/request-vote`, {
        term: currentTerm,
        candidateId: REPLICA_ID,
        lastLogIndex: log.length - 1,
        lastLogTerm: log.length > 0 ? log[log.length - 1].term : 0,
      }, { timeout: 300 });

      if (res.data.voteGranted) {
        votes++;
        console.log(`[${REPLICA_ID}] Got vote from ${peer} (total: ${votes})`);
      }
      if (res.data.term > currentTerm) {
        becomeFollower(res.data.term);
      }
    } catch (e) {
      console.log(`[${REPLICA_ID}] No response from ${peer} during election`);
    }
  });

  await Promise.all(voteRequests);

  if (state === "candidate" && votes >= 2) {
    becomeLeader();
  } else if (state === "candidate") {
    console.log(`[${REPLICA_ID}] Election failed, reverting to follower`);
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
      }, { timeout: 200 });

      // if peer is behind, sync it
      if (res.data.logLength !== undefined && res.data.logLength < commitIndex + 1) {
        console.log(`[${REPLICA_ID}] Peer ${peer} is behind, syncing from index ${res.data.logLength}`);
        syncPeer(peer, res.data.logLength);
      }
    } catch (e) {
      // peer might be down, ignore
    }
  });
}

async function syncPeer(peer, fromIndex) {
  const missing = log.filter(e => e.index >= fromIndex && e.index <= commitIndex);
  if (missing.length === 0) return;
  try {
    await axios.post(`${peer}/sync-log`, { entries: missing }, { timeout: 500 });
    console.log(`[${REPLICA_ID}] Synced ${missing.length} entries to ${peer}`);
  } catch (e) {
    console.log(`[${REPLICA_ID}] Sync to ${peer} failed`);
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
  } catch (e) {
    console.log(`[${REPLICA_ID}] Could not notify gateway`);
  }
}

// ─── Log Replication ──────────────────────────────────────────────────────────
async function appendStroke(stroke) {
  if (state !== "leader") {
    throw new Error("Not the leader");
  }

  const entry = { index: log.length, term: currentTerm, stroke };
  log.push(entry);
  console.log(`[${REPLICA_ID}] Appending stroke at index ${entry.index}`);

  let acks = 1;

  const replicationRequests = PEERS.map(async (peer) => {
    try {
      const res = await axios.post(`${peer}/append-entries`, {
        term: currentTerm,
        leaderId: REPLICA_ID,
        entry,
        prevLogIndex: entry.index - 1,
        prevLogTerm: entry.index > 0 ? log[entry.index - 1].term : 0,
        leaderCommit: commitIndex,
      }, { timeout: 300 });

      if (res.data.success) acks++;
    } catch (e) {
      console.log(`[${REPLICA_ID}] Replication to ${peer} failed`);
    }
  });

  await Promise.all(replicationRequests);

  const alivePeers = 1 + PEERS.length;
  const majority = Math.floor(alivePeers / 2) + 1;

  if (acks >= majority) {
    commitIndex = entry.index;
    console.log(`[${REPLICA_ID}] Committed stroke at index ${commitIndex}`);
  
    if (onCommitCallback) onCommitCallback(entry.stroke);
  
    return true;
  }
  
  // 🔥 IMPORTANT CHANGE
  console.log(`[${REPLICA_ID}] Majority not reached, but not failing request`);
  return true;
}
// ─── RPC Handlers ────────────────────────────────────────────────────────────
function handleRequestVote({ term, candidateId, lastLogIndex, lastLogTerm }) {
  if (term > currentTerm) becomeFollower(term);

  const logOk =
    lastLogIndex >= log.length - 1 &&
    lastLogTerm >= (log.length > 0 ? log[log.length - 1].term : 0);

  const voteGranted =
    term >= currentTerm &&
    (votedFor === null || votedFor === candidateId) &&
    logOk;

  if (voteGranted) {
    votedFor = candidateId;
    resetElectionTimer();
  }

  console.log(`[${REPLICA_ID}] Vote request from ${candidateId}: ${voteGranted}`);
  return { term: currentTerm, voteGranted };
}

function handleHeartbeat({ term, leaderId: incomingLeader }) {
  if (term >= currentTerm) {
    if (term > currentTerm) becomeFollower(term);
    state = "follower";
    leaderId = incomingLeader;
    resetElectionTimer();
  }
  return { success: true, logLength: log.length };
}

function handleAppendEntries({ term, leaderId: incomingLeader, entry, prevLogIndex, leaderCommit }) {
  if (term < currentTerm) return { success: false, term: currentTerm };

  if (term > currentTerm) becomeFollower(term);
  leaderId = incomingLeader;
  resetElectionTimer();

  if (prevLogIndex >= 0 && (!log[prevLogIndex] || log[prevLogIndex].term !== entry.term)) {
    return { success: false, logLength: log.length };
  }

  log.push(entry);

  if (leaderCommit > commitIndex) {
    commitIndex = Math.min(leaderCommit, log.length - 1);
  }

  console.log(`[${REPLICA_ID}] Appended entry at index ${entry.index}`);
  return { success: true };
}

function handleSyncLog(fromIndex) {
  const missing = log.filter(e => e.index >= fromIndex && e.index <= commitIndex);
  return missing;
}

// ─── Getters ──────────────────────────────────────────────────────────────────
function getStatus() {
  return { state, currentTerm, leaderId, logLength: log.length, commitIndex };
}

// ─── Init ─────────────────────────────────────────────────────────────────────
function init(commitCb) {
  onCommitCallback = commitCb;
  resetElectionTimer();
  console.log(`[${REPLICA_ID}] RAFT initialized as follower (term ${currentTerm})`);
}

module.exports = {
  init,
  appendStroke,
  handleRequestVote,
  handleHeartbeat,
  handleAppendEntries,
  handleSyncLog,
  getStatus,
};