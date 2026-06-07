# At the top of replica/main.py, add this after imports:
import asyncio
import os
import random
import time
import httpx
from asyncio import Lock
from fastapi import FastAPI
from pydantic import BaseModel
from contextlib import asynccontextmanager

# ── Single lock for all state mutations ───────────────────
_lock = Lock()

# ── Config ────────────────────────────────────────────────
REPLICA_ID = os.getenv("REPLICA_ID", "replica1")
PORT       = int(os.getenv("REPLICA_PORT", 8001))
PEERS      = [p for p in os.getenv("PEERS", "").split(",") if p]

HEARTBEAT_INTERVAL   = 0.15   # 150ms — matches spec
ELECTION_TIMEOUT_MIN = 0.5    # 500ms — matches spec
ELECTION_TIMEOUT_MAX = 1.5    # wider to reduce split votes

# ── State ─────────────────────────────────────────────────
node = {
    "role":         "follower",
    "term":         0,
    "voted_for":    None,      # stored as (term, candidate_id) tuple
    "log":          [],
    "commit_index": -1,
    "leader_id":    None,
    "election_at":  0,         # epoch time when next election fires
}

def new_election_timeout():
    return time.time() + random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

# Stagger startup so all 3 don't fire simultaneously
_stagger = {"replica1": 0.1, "replica2": 0.45, "replica3": 0.8}
node["election_at"] = time.time() + _stagger.get(REPLICA_ID, 0.3) + random.uniform(0.05, 0.2)

# ── Models ────────────────────────────────────────────────
class VoteRequest(BaseModel):
    term:           int
    candidate_id:   str
    last_log_index: int
    last_log_term:  int

class AppendEntriesRequest(BaseModel):
    term:           int
    leader_id:      str
    prev_log_index: int
    prev_log_term:  int
    entries:        list
    leader_commit:  int

class StrokeRequest(BaseModel):
    stroke: dict

class SyncRequest(BaseModel):
    from_index: int

# ── Election timer ────────────────────────────────────────
async def election_timer():
    while True:
        await asyncio.sleep(0.05)
        if node["role"] == "leader":
            continue
        if time.time() >= node["election_at"]:
            await start_election()

async def start_election():
    async with _lock:
        node["election_at"] = new_election_timeout()
        node["role"]        = "candidate"
        node["term"]       += 1
        node["voted_for"]   = (node["term"], REPLICA_ID)
        current_term        = node["term"]

    print(f"[{REPLICA_ID}] ── Election term {current_term}")

    last_log_index = len(node["log"]) - 1
    last_log_term  = node["log"][-1]["term"] if node["log"] else 0
    votes          = 1

    async with httpx.AsyncClient(timeout=0.4) as client:
        results = await asyncio.gather(*[
            ask_for_vote(client, peer, current_term, last_log_index, last_log_term)
            for peer in PEERS
        ], return_exceptions=True)

    votes += sum(1 for r in results if r is True)

    async with _lock:
        if node["role"] != "candidate" or node["term"] != current_term:
            print(f"[{REPLICA_ID}] Election {current_term} aborted")
            return
        if votes >= 2:
            pass  # become_leader handles its own lock
        else:
            print(f"[{REPLICA_ID}] Lost ({votes} votes) — backing off")
            node["role"]        = "follower"
            node["voted_for"]   = None
            node["election_at"] = time.time() + random.uniform(1.5, 3.0)
            return

    if votes >= 2:
        await become_leader(current_term)

async def ask_for_vote(client, peer, term, last_log_index, last_log_term):
    try:
        r         = await client.post(f"{peer}/request-vote", json={
            "term":           term,
            "candidate_id":   REPLICA_ID,
            "last_log_index": last_log_index,
            "last_log_term":  last_log_term,
        })
        data      = r.json()
        peer_term = data.get("term", 0)
        if peer_term > node["term"]:
            async with _lock:
                node["term"]        = peer_term
                node["role"]        = "follower"
                node["voted_for"]   = None
                node["election_at"] = new_election_timeout()
            return False
        return data.get("vote_granted", False)
    except Exception:
        return False

async def become_leader(current_term):
    async with _lock:
        if node["term"] != current_term:
            return  # pre-empted
        node["role"]      = "leader"
        node["leader_id"] = REPLICA_ID
    print(f"[{REPLICA_ID}] ★ LEADER term {node['term']}")
    asyncio.create_task(heartbeat_loop())

# ── Heartbeat loop (leader only) ──────────────────────────
async def heartbeat_loop():
    while node["role"] == "leader":
        async with httpx.AsyncClient(timeout=0.3) as client:
            await asyncio.gather(*[
                send_heartbeat(client, peer) for peer in PEERS
            ], return_exceptions=True)
        await asyncio.sleep(HEARTBEAT_INTERVAL)

async def send_heartbeat(client, peer):
    prev_idx = len(node["log"]) - 1
    prev_term = node["log"][prev_idx]["term"] if prev_idx >= 0 else 0
    try:
        r         = await client.post(f"{peer}/append-entries", json={
            "term":           node["term"],
            "leader_id":      REPLICA_ID,
            "prev_log_index": prev_idx,
            "prev_log_term":  prev_term,
            "entries":        [],
            "leader_commit":  node["commit_index"],
        })
        data      = r.json()
        peer_term = data.get("term", 0)
        if peer_term > node["term"]:
            async with _lock:
                print(f"[{REPLICA_ID}] Peer term {peer_term} > ours {node['term']} — stepping down")
                node["term"]        = peer_term
                node["role"]        = "follower"
                node["voted_for"]   = None
                node["election_at"] = new_election_timeout()
            return

        if not data.get("success", True):
            behind = data.get("log_length")
            if behind is not None:
                asyncio.create_task(catchup(peer, behind))
    except Exception:
        pass

# ── App ───────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    print(f"[{REPLICA_ID}] Starting | peers: {PEERS}")
    asyncio.create_task(election_timer())
    yield

app = FastAPI(lifespan=lifespan)

# ── /request-vote ─────────────────────────────────────────
@app.post("/request-vote")
async def request_vote(req: VoteRequest):
    async with _lock:
        if req.term > node["term"]:
            node["term"]        = req.term
            node["role"]        = "follower"
            node["voted_for"]   = None
            node["election_at"] = new_election_timeout()

        if req.term < node["term"]:
            return {"vote_granted": False, "term": node["term"]}

        already_voted = (
            node["voted_for"] is not None and
            node["voted_for"][0] == req.term and
            node["voted_for"][1] != req.candidate_id
        )
        if already_voted:
            return {"vote_granted": False, "term": node["term"]}

        my_last_index = len(node["log"]) - 1
        my_last_term  = node["log"][-1]["term"] if node["log"] else 0
        log_ok = (
            req.last_log_term > my_last_term or
            (req.last_log_term == my_last_term and req.last_log_index >= my_last_index)
        )

        if log_ok:
            node["voted_for"]   = (req.term, req.candidate_id)
            node["role"]        = "follower"
            node["election_at"] = new_election_timeout()
            print(f"[{REPLICA_ID}] Voted {req.candidate_id} term {req.term}")
            return {"vote_granted": True, "term": node["term"]}

        return {"vote_granted": False, "term": node["term"]}
    
# ── /heartbeat ────────────────────────────────────────────
@app.post("/heartbeat")
async def heartbeat(data: dict):
    async with _lock:
        incoming_term = data.get("term", 0)
        leader_id     = data.get("leader_id")

        if incoming_term >= node["term"]:
            # Valid heartbeat — accept it and reset timer
            if incoming_term > node["term"]:
                node["voted_for"] = None
            node["term"]        = incoming_term
            node["role"]        = "follower"
            node["leader_id"]   = leader_id
            node["election_at"] = new_election_timeout()
        # If incoming_term < node["term"] — IGNORE completely
        # Do NOT reset election_at — stale heartbeats must not suppress elections

    return {"term": node["term"], "ok": True}

# ── /append-entries ───────────────────────────────────────
@app.post("/append-entries")
async def append_entries(req: AppendEntriesRequest):
    async with _lock:
        if req.term < node["term"]:
            return {"success": False, "term": node["term"]}

        if req.term > node["term"]:
            node["voted_for"] = None
        node["term"]        = req.term
        node["role"]        = "follower"
        node["leader_id"]   = req.leader_id
        node["election_at"] = new_election_timeout()

        if req.prev_log_index >= 0:
            if len(node["log"]) <= req.prev_log_index:
                return {"success": False, "log_length": len(node["log"])}
            if node["log"][req.prev_log_index]["term"] != req.prev_log_term:
                node["log"] = node["log"][:req.prev_log_index]
                return {"success": False, "log_length": len(node["log"])}

        for entry in req.entries:
            idx = entry["index"]
            if idx < len(node["log"]):
                if node["log"][idx]["term"] != entry["term"]:
                    node["log"] = node["log"][:idx]
                    node["log"].append(entry)
            else:
                node["log"].append(entry)

        if req.leader_commit > node["commit_index"]:
            node["commit_index"] = min(req.leader_commit, len(node["log"]) - 1)

        return {"success": True, "term": node["term"]}

# ── /sync-log ─────────────────────────────────────────────
@app.post("/sync-log")
async def sync_log(req: SyncRequest):
    missing = node["log"][req.from_index:]
    return {"entries": missing, "commit_index": node["commit_index"]}

# ── /stroke ───────────────────────────────────────────────
@app.post("/stroke")
async def receive_stroke(req: StrokeRequest):
    if node["role"] != "leader":
        return {"error": "not leader", "leader": node["leader_id"]}

    index     = len(node["log"])
    prev_idx  = index - 1
    prev_term = node["log"][prev_idx]["term"] if prev_idx >= 0 else 0
    entry     = {"term": node["term"], "index": index, "stroke": req.stroke}
    node["log"].append(entry)

    acks = 1
    async with httpx.AsyncClient(timeout=0.5) as client:
        results = await asyncio.gather(*[
            replicate(client, peer, prev_idx, prev_term, entry)
            for peer in PEERS
        ], return_exceptions=True)

    for result in results:
        if isinstance(result, dict) and result.get("success"):
            acks += 1
        elif isinstance(result, dict) and not result.get("success"):
            peer = result.get("_peer")
            behind = result.get("log_length", 0)
            if peer:
                asyncio.create_task(catchup(peer, behind))

    if acks >= 2:
        node["commit_index"] = index
        print(f"[{REPLICA_ID}] ✓ Stroke {index} ({acks}/3 acks)")
        return {"committed": True, "index": index}

    node["log"].pop()
    return {"committed": False, "reason": "no majority"}

async def replicate(client, peer, prev_idx, prev_term, entry):
    try:
        r      = await client.post(f"{peer}/append-entries", json={
            "term":           node["term"],
            "leader_id":      REPLICA_ID,
            "prev_log_index": prev_idx,
            "prev_log_term":  prev_term,
            "entries":        [entry],
            "leader_commit":  node["commit_index"],
        })
        result          = r.json()
        result["_peer"] = peer
        return result
    except Exception:
        return {"success": False, "_peer": peer}

async def catchup(peer, from_index):
    if node["role"] != "leader" or from_index >= len(node["log"]):
        return
    missing  = node["log"][from_index:]
    prev_idx = from_index - 1
    prev_term = node["log"][prev_idx]["term"] if prev_idx >= 0 else 0
    try:
        async with httpx.AsyncClient(timeout=1.0) as client:
            await client.post(f"{peer}/append-entries", json={
                "term":           node["term"],
                "leader_id":      REPLICA_ID,
                "prev_log_index": prev_idx,
                "prev_log_term":  prev_term,
                "entries":        missing,
                "leader_commit":  node["commit_index"],
            })
    except Exception:
        pass

# ── /status & /health ─────────────────────────────────────
@app.get("/status")
async def status():
    return {
        "id":           REPLICA_ID,
        "role":         node["role"],
        "term":         node["term"],
        "leader":       node["leader_id"],
        "log_length":   len(node["log"]),
        "commit_index": node["commit_index"],
    }

@app.get("/health")
async def health():
    return {"status": "ok", "id": REPLICA_ID}
