# Import asyncio for non-blocking delays (sleep) and running background tasks concurrently
import asyncio
# Import logging to print formatted, timestamped status messages to the console
import logging
# Import os to read environment variables (NODE_ID and TOTAL_NODES) from Docker
import os
# Import asynccontextmanager to define startup and shutdown hooks for the FastAPI app
from contextlib import asynccontextmanager
# Import List for type annotations
from typing import List

# Import httpx, an asynchronous HTTP client used to send requests to neighbor nodes
import httpx
# Import FastAPI to create the REST API server for each node
from fastapi import FastAPI
# Import BaseModel from Pydantic to automatically validate incoming JSON payloads
from pydantic import BaseModel

# Configure the global logging format to display timestamp, Node ID, and message
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | [Node %(name)s] %(message)s",
    datefmt="%H:%M:%S",
)

# Read this container's unique ID from the environment (defaults to 1 if not set)
NODE_ID = int(os.getenv("NODE_ID", "1"))
# Read the total number of nodes in the cluster ring (defaults to 7)
TOTAL_NODES = int(os.getenv("TOTAL_NODES", "7"))
# Create a logger instance named after this node's ID
logger = logging.getLogger(str(NODE_ID))


# Define a class to hold the node's mutable cluster state in memory
class RingState:
    # Initialize default state values when the node boots up
    def __init__(self):
        # Stores the ID of the currently elected leader (None until an election completes)
        self.leader_id: int | None = None
        # Flag to prevent this node from starting duplicate overlapping elections
        self.election_in_progress: bool = False


# Instantiate a single shared state object for this node
state = RingState()


# Define the JSON schema for messages passed around during an ELECTION phase
class ElectionMessage(BaseModel):
    # The ID of the node that originally started this election
    initiator_id: int
    # A list collecting the IDs of all alive nodes the token has visited so far
    active_ids: List[int]


# Define the JSON schema for messages passed around during the COORDINATOR phase
class CoordinatorMessage(BaseModel):
    # The ID of the node announcing the election result (so it knows when the message returns)
    initiator_id: int
    # The winning node ID (highest active ID) that is now the new leader
    leader_id: int


# Helper function to compute the clockwise sequence of neighbor node IDs
def get_ring_order() -> List[int]:
    """Returns node IDs in clockwise order starting immediately after NODE_ID."""
    # Use modulo arithmetic to wrap around from TOTAL_NODES back to 1
    return [((NODE_ID - 1 + offset) % TOTAL_NODES) + 1 for offset in range(1, TOTAL_NODES + 1)]


# Asynchronously forward a JSON payload to the next reachable neighbor in the ring
async def forward_to_next_alive(endpoint: str, payload: dict) -> bool:
    """Attempts to send a POST message to the next reachable node in the ring."""
    # Open an async HTTP client with a strict 1.5-second timeout to detect dead nodes quickly
    async with httpx.AsyncClient(timeout=1.5) as client:
        # Iterate through neighbor IDs in clockwise order
        for target_id in get_ring_order():
            # Check if we looped all the way back to ourselves without finding an alive neighbor
            if target_id == NODE_ID:
                # Return False to indicate no other nodes in the ring are reachable
                return False
            # Construct the Docker internal DNS URL for the target node (e.g., http://node4:8000/election)
            url = f"http://node{target_id}:8000{endpoint}"
            try:
                # Send an async HTTP POST request with the JSON payload
                resp = await client.post(url, json=payload)
                # If the neighbor responded with HTTP 200 OK, forwarding succeeded
                if resp.status_code == 200:
                    return True
            # Catch network errors, timeouts, or DNS failures if the target container is stopped/crashed
            except httpx.RequestError:
                # Skip the dead node and immediately try the next clockwise neighbor
                continue
    # Return False if the loop finishes without successfully contacting any node
    return False


# Function to initiate a brand-new ring election from this node
async def start_election(reason: str):
    """Initiates a new token ring election."""
    # Abort if an election is already underway on this node
    if state.election_in_progress:
        return

    # Mark that an election is now active
    state.election_in_progress = True
    # Log why the election started and show the initial token list containing only this node
    logger.info(f"Starting ELECTION ({reason}). Passing token with IDs: [{NODE_ID}]")

    # Create the initial ElectionMessage with this node as initiator and first active member
    msg = ElectionMessage(initiator_id=NODE_ID, active_ids=[NODE_ID])
    # Send the election token to the next alive neighbor in the ring
    forwarded = await forward_to_next_alive("/election", msg.model_dump())

    # Check if forwarding failed completely (meaning all other nodes are offline)
    if not forwarded:
        # Elect self as the leader since no other nodes exist
        state.leader_id = NODE_ID
        # Reset the election flag
        state.election_in_progress = False
        # Log self-election
        logger.info(f"No other nodes reachable. Electing self (Node {NODE_ID}) as LEADER.")


# Background health-check loop that continuously monitors the current leader
async def monitor_leader():
    """Background task that checks if the current leader is still alive."""
    # Wait 5 seconds on startup so all Docker containers have time to initialize
    await asyncio.sleep(5)
    # Create a persistent async HTTP client with a 1.5-second timeout for health pings
    async with httpx.AsyncClient(timeout=1.5) as client:
        # Run indefinitely for the lifetime of the container
        while True:
            # Wait 3 seconds between health checks
            await asyncio.sleep(3)
            # Read the current leader ID from state
            leader = state.leader_id
            # Skip health check if no leader is set, if I am the leader, or if an election is already running
            if leader is None or leader == NODE_ID or state.election_in_progress:
                continue

            try:
                # Ping the leader's /health endpoint
                resp = await client.get(f"http://node{leader}:8000/health")
                # Treat any non-200 HTTP status code as a leader failure
                if resp.status_code != 200:
                    raise httpx.RequestError("Unhealthy status")
            # Catch timeouts or connection refused errors when the leader container dies
            except httpx.RequestError:
                # Log that the leader has failed
                logger.warning(f"Leader Node {leader} stopped responding!")
                # Clear the dead leader ID from local state
                state.leader_id = None
                # Trigger a new ring election to pick a replacement leader
                await start_election(reason=f"Leader Node {leader} failed")


# Define FastAPI's lifespan manager to run background tasks when the server starts
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Inner coroutine to trigger an initial election shortly after boot
    async def startup_trigger():
        # Stagger startup delay by NODE_ID * 0.2s so nodes don't all start elections at the exact same millisecond
        await asyncio.sleep(2 + (NODE_ID * 0.2))
        # Kick off an election so a new/restarted node integrates into the cluster
        await start_election(reason="Node started/joined")

    # Schedule startup_trigger to run concurrently in the background
    asyncio.create_task(startup_trigger())
    # Schedule the infinite monitor_leader loop to run concurrently in the background
    asyncio.create_task(monitor_leader())
    # Hand control back to FastAPI to start serving HTTP requests
    yield


# Initialize the FastAPI web application with the configured lifespan hooks
app = FastAPI(lifespan=lifespan)


# Endpoint used by other nodes (and docker exec curl) to verify this node is alive
@app.get("/health")
async def health():
    # Return JSON status along with this node's ID and who it believes the leader is
    return {"status": "alive", "node_id": NODE_ID, "leader_id": state.leader_id}


# Endpoint that receives incoming ELECTION tokens from the previous neighbor in the ring
@app.post("/election")
async def receive_election(msg: ElectionMessage):
    # Check if the token originated from this node and has completed a full lap around the ring
    if msg.initiator_id == NODE_ID:
        # Pick the highest active node ID collected in the token as the new leader
        new_leader = max(msg.active_ids)
        # Update local state with the new leader
        state.leader_id = new_leader
        # Mark the election phase as finished
        state.election_in_progress = False
        # Log the list of active nodes and the newly elected leader
        logger.info(
            f"ELECTION token returned! Active nodes: {msg.active_ids} -> New LEADER is Node {new_leader}"
        )

        # Build a COORDINATOR message to broadcast the winner around the ring
        coord_msg = CoordinatorMessage(initiator_id=NODE_ID, leader_id=new_leader)
        # Forward the coordinator announcement to the next alive neighbor
        await forward_to_next_alive("/coordinator", coord_msg.model_dump())
        # Respond to the sender that the election is complete
        return {"status": "election_complete", "leader": new_leader}

    # Otherwise, this node is a participant forwarding someone else's election token
    state.election_in_progress = True
    # Add this node's ID to the active list if it isn't already there
    if NODE_ID not in msg.active_ids:
        msg.active_ids.append(NODE_ID)

    # Log the updated list of active IDs and forward the token clockwise
    logger.info(f"Received ELECTION token -> forwarding IDs {msg.active_ids}")
    forwarded = await forward_to_next_alive("/election", msg.model_dump())

    # If forwarding returned False, the original initiator must have crashed mid-election
    if not forwarded:
        # Reset local election flag so this node can start a fresh election cleanly
        state.election_in_progress = False
        # Take over as the new initiator
        await start_election(reason="Initiator died mid-election")

    # Acknowledge receipt of the token to the sender
    return {"status": "forwarded"}


# Endpoint that receives COORDINATOR announcements broadcasting the elected leader
@app.post("/coordinator")
async def receive_coordinator(msg: CoordinatorMessage):
    # Check if the announcement returned to the node that originally sent it
    if msg.initiator_id == NODE_ID:
        # Log that every alive node in the ring has been notified; stop forwarding
        logger.info(f"COORDINATOR announcement completed full ring. Leader confirmed: Node {msg.leader_id}")
        return {"status": "announcement_complete"}

    # Update local state with the newly announced leader ID
    state.leader_id = msg.leader_id
    # Clear the election-in-progress flag
    state.election_in_progress = False
    # Log acknowledgment of the new leader
    logger.info(f"Acknowledged new LEADER: Node {msg.leader_id}. Forwarding announcement...")

    # Pass the coordinator announcement onward to the next alive neighbor in the ring
    await forward_to_next_alive("/coordinator", msg.model_dump())
    # Acknowledge receipt to the previous neighbor
    return {"status": "acknowledged"}
