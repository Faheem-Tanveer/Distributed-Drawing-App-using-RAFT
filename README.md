# 🧠 Distributed Drawing App using RAFT

A fault-tolerant distributed system that implements a simplified version of the **RAFT consensus algorithm** to enable real-time collaborative drawing.

---

## 🚀 Features

- 🗳️ Leader Election  
- 🔁 Log Replication  
- 💥 Fault Tolerance (Leader Failure Recovery)  
- 🔄 Catch-up Sync for Restarted Nodes  
- 🌐 Real-time Drawing via WebSockets  
- 🐳 Fully Dockerized System  

---

## 🏗️ Architecture

The system consists of:

- **3 Replica Nodes** → Implement RAFT protocol  
- **1 Gateway Server** → Handles client communication  
- **WebSocket Clients** → Send drawing strokes  

### Flow:

1. A leader is elected among replicas  
2. Clients send strokes → Gateway  
3. Gateway forwards to Leader  
4. Leader replicates to followers  
5. Once committed → broadcast to all clients  
6. If leader fails → new leader elected automatically  

---

## 🔁 RAFT Implementation Details

- Heartbeat-based leader maintenance  
- Election timeout for leader selection  
- Majority-based commit logic  
- Custom **log catch-up mechanism**:
  - Followers report `logLength`
  - Leader pushes missing entries via `/sync-log`

---

## 🧪 Testing the System

### ▶️ Start the system

```bash
docker-compose up --build
Kill the leader
docker stop project-replica2-1
🔄 Restart a node
docker start project-replica2-1
📊 Check replica status
docker exec project-replica1-1 wget -qO- http://localhost:3001/status

⸻

✅ Expected Behavior
	•	New leader is elected automatically
	•	System continues processing strokes
	•	Restarted nodes synchronize missing logs
	•	All replicas eventually reach consistency

⸻

⚠️ Limitations
	•	Logs are stored in-memory (no persistence)
	•	Simplified RAFT (no nextIndex / matchIndex)
	•	Designed for learning/demo purposes

⸻

📦 Tech Stack
	•	Node.js
	•	Express
	•	WebSockets (ws)
	•	Docker & Docker Compose

⸻

🎯 Learning Outcomes

This project demonstrates:
	•	Distributed consensus (RAFT)
	•	Fault-tolerant system design
	•	Leader election and failover
	•	State synchronization across nodes

⸻

👨‍💻 Author

Faheem Mir

⸻

⭐ If you found this useful

Give it a star ⭐ on GitHub!
