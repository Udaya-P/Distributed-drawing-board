import asyncio
import os
import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from contextlib import asynccontextmanager
from fastapi.middleware.cors import CORSMiddleware

# ── Config ────────────────────────────────────────────
REPLICA_URLS = [u for u in os.getenv("REPLICA_URLS", "").split(",") if u]

# ── State ─────────────────────────────────────────────
clients: list[WebSocket] = []   # all connected browser clients
current_leader: str | None = None

replica_statuses: dict = {}
cluster_timeline: list[dict] = []
last_event_key: str | None = None

# ── Leader discovery (runs in background) ─────────────
# Shared client at module level — reuse connections instead of creating new ones
_http_client: httpx.AsyncClient | None = None

async def get_client():
    global _http_client
    if _http_client is None or _http_client.is_closed:
        _http_client = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=1.0, read=1.0, write=1.0, pool=1.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
    return _http_client

def record_cluster_event(kind: str, message: str, **details):
    global last_event_key
    event_key = f"{kind}:{message}:{details.get('replica')}:{details.get('term')}:{details.get('leader')}"
    if event_key == last_event_key:
        return

    cluster_timeline.append({
        "ts": asyncio.get_running_loop().time(),
        "kind": kind,
        "message": message,
        **details,
    })
    last_event_key = event_key

    if len(cluster_timeline) > 250:
        del cluster_timeline[:len(cluster_timeline) - 250]

async def find_leader():
    global current_leader, replica_statuses
    while True:
        client = await get_client()
        new_leader = None
        new_statuses = {}
        previous_statuses = replica_statuses

        for url in REPLICA_URLS:
            name = url.split("//")[1].split(":")[0]
            try:
                r = await client.get(f"{url}/status")
                data = r.json()
                new_statuses[name] = data
                print(f"[Gateway] {url} → role={data.get('role')} term={data.get('term')}")
                if data.get("role") == "leader" and new_leader is None:
                    new_leader = url
            except Exception as e:
                print(f"[Gateway] {url} → FAILED: {e}")
                new_statuses[name] = {
                    "role": "dead", "term": None,
                    "log_length": 0, "commit_index": -1,
                }

        for name, status in new_statuses.items():
            prev = previous_statuses.get(name, {})
            prev_role = prev.get("role")
            role = status.get("role")
            if prev_role != role:
                if role == "leader":
                    record_cluster_event(
                        "leader_elected",
                        f"{name} elected leader",
                        replica=name,
                        term=status.get("term"),
                        leader=name,
                    )
                elif role == "dead":
                    record_cluster_event(
                        "replica_down",
                        f"{name} became unavailable",
                        replica=name,
                        term=status.get("term"),
                        leader=status.get("leader"),
                    )
                elif prev_role == "dead" and role in {"follower", "leader"}:
                    record_cluster_event(
                        "replica_rejoined",
                        f"{name} rejoined cluster",
                        replica=name,
                        term=status.get("term"),
                        leader=status.get("leader"),
                    )
                elif prev_role == "leader" and role == "follower":
                    record_cluster_event(
                        "leader_stepped_down",
                        f"{name} stepped down",
                        replica=name,
                        term=status.get("term"),
                        leader=status.get("leader"),
                    )

        # Update cached statuses
        replica_statuses = new_statuses

        if new_leader:
            if current_leader != new_leader:
                print(f"[Gateway] ✓ Leader → {new_leader}")
            current_leader = new_leader
        else:
            print(f"[Gateway] No leader — keeping: {current_leader}")

        await asyncio.sleep(0.5)

# ── Broadcast to all connected clients ────────────────
async def broadcast(data: dict):
    dead = []
    for ws in clients:
        try:
            await ws.send_json(data)
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.remove(ws)

# ── Lifespan: start background task ───────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(find_leader())
    yield
    global _http_client
    if _http_client:
        await _http_client.aclose()

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── WebSocket endpoint ────────────────────────────────
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.append(ws)
    print(f"[Gateway] Client connected. Total: {len(clients)}")

    try:
        while True:
            stroke = await ws.receive_json()

            if not current_leader:
                # No leader yet — tell client to retry
                await ws.send_json({"error": "no_leader"})
                continue

            # Forward stroke to leader
            try:
                async with httpx.AsyncClient(timeout=1.0) as client:
                    r = await client.post(
                        f"{current_leader}/stroke",
                        json={"stroke": stroke}
                    )
                    result = r.json()

                    if result.get("committed"):
                        # Committed — broadcast to ALL clients
                        await broadcast(stroke)
                    elif result.get("error") == "not leader":
                        # Stale leader info — trigger re-discovery
                        print(f"[Gateway] Stale leader, re-routing...")
                        # Retry on the actual leader if provided
                        actual_leader = result.get("leader")
                        if actual_leader:
                            retry = await client.post(
                                f"{actual_leader}/stroke",
                                json={"stroke": stroke}
                            )
                            if retry.json().get("committed"):
                                await broadcast(stroke)

            except Exception as e:
                print(f"[Gateway] Leader unreachable: {e}")
                await ws.send_json({"error": "leader_unreachable"})

    except WebSocketDisconnect:
        clients.remove(ws)
        print(f"[Gateway] Client disconnected. Total: {len(clients)}")

# ── REST endpoints (for debugging) ────────────────────
@app.get("/leader")
async def get_leader():
    return {
        "leader":  current_leader,
        "clients": len(clients),
    }

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/cluster-status")
async def cluster_status():
    return replica_statuses

@app.get("/replay-log")
async def replay_log():
    if not current_leader:
        return {"error": "no_leader"}

    client = await get_client()
    try:
        status_resp = await client.get(f"{current_leader}/status")
        status = status_resp.json()

        log_resp = await client.post(
            f"{current_leader}/sync-log",
            json={"from_index": 0},
        )
        payload = log_resp.json()
        entries = payload.get("entries", [])
        commit_index = payload.get("commit_index", -1)

        committed_entries = [
            entry for entry in entries
            if entry.get("index", -1) <= commit_index
        ]

        return {
            "leader": status.get("id"),
            "term": status.get("term"),
            "commit_index": commit_index,
            "entries": committed_entries,
        }
    except Exception as e:
        return {"error": "replay_unavailable", "detail": str(e)}

@app.get("/cluster-timeline")
async def get_cluster_timeline():
    base_time = cluster_timeline[0]["ts"] if cluster_timeline else None
    events = []
    for event in cluster_timeline:
        elapsed_ms = 0
        if base_time is not None:
            elapsed_ms = int((event["ts"] - base_time) * 1000)
        events.append({
            "elapsed_ms": elapsed_ms,
            **{k: v for k, v in event.items() if k != "ts"},
        })
    return {"events": events}
