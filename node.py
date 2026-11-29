import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import List

import httpx
from fastapi import FastAPI
from pydantic import BaseModel

# Configure clean console logging for students
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | [Node %(name)s] %(message)s",
    datefmt="%H:%M:%S",
)

NODE_ID = int(os.getenv("NODE_ID", "1"))
TOTAL_NODES = int(os.getenv("TOTAL_NODES", "7"))
logger = logging.getLogger(str(NODE_ID))


class RingState:
    def __init__(self):
        self.leader_id: int | None = None
        self.election_in_progress: bool = False


state = RingState()


class ElectionMessage(BaseModel):
    initiator_id: int
    active_ids: List[int]


class CoordinatorMessage(BaseModel):
    initiator_id: int
    leader_id: int


def get_ring_order() -> List[int]:
    """Returns node IDs in clockwise order starting immediately after NODE_ID."""
    return [((NODE_ID - 1 + offset) % TOTAL_NODES) + 1 for offset in range(1, TOTAL_NODES + 1)]


async def forward_to_next_alive(endpoint: str, payload: dict) -> bool:
    """Attempts to send a POST message to the next reachable node in the ring."""
    async with httpx.AsyncClient(timeout=1.5) as client:
        for target_id in get_ring_order():
            if target_id == NODE_ID:
                # Wrapped all the way around; no other nodes are alive
                return False
            url = f"http://node{target_id}:8000{endpoint}"
            try:
                resp = await client.post(url, json=payload)
                if resp.status_code == 200:
                    return True
            except httpx.RequestError:
                # Target node is down/unreachable; skip to the next node in the ring
                continue
    return False


async def start_election(reason: str):
    """Initiates a new token ring election."""
    if state.election_in_progress:
        return

    state.election_in_progress = True
    logger.info(f"Starting ELECTION ({reason}). Passing token with IDs: [{NODE_ID}]")

    msg = ElectionMessage(initiator_id=NODE_ID, active_ids=[NODE_ID])
    forwarded = await forward_to_next_alive("/election", msg.model_dump())

    if not forwarded:
        # Only this node is alive in the cluster
        state.leader_id = NODE_ID
        state.election_in_progress = False
        logger.info(f"No other nodes reachable. Electing self (Node {NODE_ID}) as LEADER.")


async def monitor_leader():
    """Background task that checks if the current leader is still alive."""
    await asyncio.sleep(5)  # Initial grace period for containers to boot
    async with httpx.AsyncClient(timeout=1.5) as client:
        while True:
            await asyncio.sleep(3)
            leader = state.leader_id
            if leader is None or leader == NODE_ID or state.election_in_progress:
                continue

            try:
                resp = await client.get(f"http://node{leader}:8000/health")
                if resp.status_code != 200:
                    raise httpx.RequestError("Unhealthy status")
            except httpx.RequestError:
                logger.warning(f"Leader Node {leader} stopped responding!")
                state.leader_id = None
                await start_election(reason=f"Leader Node {leader} failed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Trigger election when node starts or rejoins
    async def startup_trigger():
        await asyncio.sleep(2 + (NODE_ID * 0.2))  # Slight stagger to reduce simultaneous startup collisions
        await start_election(reason="Node started/joined")

    asyncio.create_task(startup_trigger())
    asyncio.create_task(monitor_leader())
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "alive", "node_id": NODE_ID, "leader_id": state.leader_id}


@app.post("/election")
async def receive_election(msg: ElectionMessage):
    if msg.initiator_id == NODE_ID:
        # Token completed a full circuit around the ring
        new_leader = max(msg.active_ids)
        state.leader_id = new_leader
        state.election_in_progress = False
        logger.info(
            f"ELECTION token returned! Active nodes: {msg.active_ids} -> New LEADER is Node {new_leader}"
        )

        coord_msg = CoordinatorMessage(initiator_id=NODE_ID, leader_id=new_leader)
        await forward_to_next_alive("/coordinator", coord_msg.model_dump())
        return {"status": "election_complete", "leader": new_leader}

    # Append own ID if not already present and forward around the ring
    state.election_in_progress = True
    if NODE_ID not in msg.active_ids:
        msg.active_ids.append(NODE_ID)

    logger.info(f"Received ELECTION token -> forwarding IDs {msg.active_ids}")
    forwarded = await forward_to_next_alive("/election", msg.model_dump())

    if not forwarded:
        # Initiator died mid-election; take over
        state.election_in_progress = False
        await start_election(reason="Initiator died mid-election")

    return {"status": "forwarded"}


@app.post("/coordinator")
async def receive_coordinator(msg: CoordinatorMessage):
    if msg.initiator_id == NODE_ID:
        logger.info(f"COORDINATOR announcement completed full ring. Leader confirmed: Node {msg.leader_id}")
        return {"status": "announcement_complete"}

    state.leader_id = msg.leader_id
    state.election_in_progress = False
    logger.info(f"Acknowledged new LEADER: Node {msg.leader_id}. Forwarding announcement...")

    await forward_to_next_alive("/coordinator", msg.model_dump())
    return {"status": "acknowledged"}
