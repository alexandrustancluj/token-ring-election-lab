# Distributed Systems Lab: Token Ring Leader Election

## 1. Learning Objectives
By completing this lab, you will:
* Understand how decentralized nodes coordinate to elect a single **leader (coordinator)** without shared memory.
* Observe how a **virtual ring topology** routes messages dynamically around crashed or stopped nodes.
* Analyze message complexity, failure detection via heartbeats, and race conditions in distributed systems.

---

## 2. System Architecture & Topology

This environment runs **7 independent containers** (`node1` through `node7`) connected via a virtual Docker bridge network (`ring_net`). Each container runs the exact same FastAPI application (`node.py`), differentiated only by its `NODE_ID` environment variable.

### Virtual Ring Topology
Messages travel clockwise around the ring:
```text
   [Node 1] ──▶ [Node 2] ──▶ [Node 3]
      ▲                         │
      │                         ▼
   [Node 7] ◀── [Node 6] ◀── [Node 5] ◀── [Node 4]
```

If a neighbor is unreachable (e.g., `Node 7` is stopped), the sender skips it and forwards the message to the next live node in sequence (`Node 6` ──▶ `Node 1`).

---

## 3. How the Algorithm Works

The implementation uses a **Token Ring Election Algorithm** divided into three phases:

1. **Triggering an Election:**
   * A node starts an election whenever it boots/rejoins the network, or when its periodic `/health` check to the current leader times out.
   * The initiator creates an `ELECTION` token containing its own ID (`active_ids: [my_id]`) and forwards it clockwise.

2. **Circulating the Election Token (`POST /election`):**
   * Each alive node that receives the token appends its own `NODE_ID` to `active_ids` and forwards the token to its next reachable neighbor.
   * When the token completes a full circuit and returns to `initiator_id`, the initiator calculates `new_leader = max(active_ids)`.

3. **Announcing the Coordinator (`POST /coordinator`):**
   * The initiator sends a `COORDINATOR` message around the ring carrying `leader_id`.
   * Every node updates its local `leader_id` state and forwards the announcement until it returns to the initiator.

### Node REST API Endpoints

| Endpoint | Method | Purpose |
| :--- | :--- | :--- |
| `/health` | `GET` | Used by peers to verify if the current leader is still alive. |
| `/election` | `POST` | Receives an active election token, appends `NODE_ID`, and forwards it. |
| `/coordinator` | `POST` | Receives and propagates the newly elected leader ID. |

---

## 4. Getting Started

### Step 1: Build and Launch the Cluster
Open a terminal in VS Code (`Ctrl + \``) and start all 7 nodes in detached mode:
```bash
docker compose up --build -d
```

### Step 2: Monitor Cluster Logs
Stream the combined output of all containers:
```bash
docker compose logs -f
```
Wait ~5 seconds for all nodes to finish booting. Verify in the logs that **Node 7** is elected as the initial leader.

### Step 3: Inspect Individual Node State
Open a second terminal (`Ctrl + Shift + \``) and query the health endpoint of `node3` from inside the Docker network:
```bash
docker exec node3 curl -s http://node3:8000/health
```
Expected output:
```json
{"status":"alive","node_id":3,"leader_id":7}
```

---

## 5. Lab Exercises

Complete the following exercises and record your observations and answers.

### Exercise 1: Cascading Leader Failures & Recovery
**Goal:** Observe how the ring adapts when multiple high-ID nodes fail simultaneously and later rejoin.

1. While watching `docker compose logs -f` in Terminal 1, stop both `node7` and `node6` at the same time:
   ```bash
   docker stop node7 node6
   ```
2. **Observe & Answer:**
   * Which node detected the failure first?
   * Which node was elected as the new leader, and what was the exact sequence of IDs inside the `active_ids` list when the token returned to the initiator?
3. Now restart `node6` first, wait 5 seconds, and then restart `node7`:
   ```bash
   docker start node6
   sleep 5
   docker start node7
   ```
4. **Observe & Answer:**
   * How many separate elections took place during step 3? Why?

---

### Exercise 2: Message Complexity & Simultaneous Elections
**Goal:** Analyze network overhead when all nodes boot at once.

1. Restart the entire cluster cleanly:
   ```bash
   docker compose restart
   ```
2. Examine the startup logs closely. Notice that in `node.py` (line 103), there is a staggered delay:
   ```python
   await asyncio.sleep(2 + (NODE_ID * 0.2))
   ```
3. **Modify & Test:**
   * Change that line in `node.py` to a fixed delay (`await asyncio.sleep(2)`) so all 7 nodes start an election at the exact same instant.
   * Rebuild and run `docker compose up --build -d`.
4. **Observe & Answer:**
   * What happens when all 7 nodes initiate an election simultaneously?
   * How many `ELECTION` and `COORDINATOR` messages circulate around the ring in the worst case for N nodes?
   * **Bonus:** How could you modify `receive_election()` in `node.py` so that a node drops or suppresses redundant election tokens if a higher-ID election is already active?

---

### Exercise 3: Implementing Network Latency & Timeout Tuning
**Goal:** Understand the trade-off between fast failure detection and false positives under network delay.

1. In `node.py`, inspect the HTTP client timeout (`timeout=1.5`) and heartbeat interval (`asyncio.sleep(3)`).
2. **Modify & Test:**
   * Add an artificial network processing delay of **2.0 seconds** inside the `/health` endpoint of `node.py`:
     ```python
     @app.get("/health")
     async def health():
         await asyncio.sleep(2.0)
         return {"status": "alive", "node_id": NODE_ID, "leader_id": state.leader_id}
     ```
   * Rebuild and start the cluster: `docker compose up --build -d`.
3. **Observe & Answer:**
   * Watch the logs for 15 seconds. Even though `node7` is never stopped, what happens to the cluster's stability?
   * Explain why this behavior occurs in asynchronous distributed systems (referencing the relationship between timeout thresholds and network latency).
   * Revert your changes to `/health` once finished.

---

## 6. Cleanup
When you are finished with the lab, stop and remove all containers and networks:
```bash
docker compose down
```
