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
