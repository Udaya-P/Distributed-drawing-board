# Distributed Real-Time Drawing Board with Mini-RAFT Consensus

A fault-tolerant real-time collaborative drawing board built with a Mini-RAFT-inspired distributed backend. This project supports multi-client drawing, leader election, replicated stroke logs, automatic failover, restarted-node recovery, and replayable drawing history across a 3-replica backend cluster.

## Overview

I built this project to explore how distributed systems concepts like consensus, leader election, log replication, and failure recovery can be applied to a real-time collaborative application.

Instead of using a single backend server, this system uses three replica nodes. One replica acts as the leader, while the others act as followers. Every drawing stroke is treated as a log entry, replicated across the cluster, and committed only after majority acknowledgement. This ensures that the drawing state remains consistent and available even when a node fails.

The result is a distributed drawing board that:
- supports multiple simultaneous browser clients
- remains available during leader failure
- elects a new leader automatically
- synchronizes restarted replicas
- can replay the committed drawing history from the replicated log

## Features

- Real-time collaborative drawing using WebSockets
- Multi-client synchronization across browser tabs/windows
- Mini-RAFT-inspired leader election
- Term-based failover handling
- Replicated stroke log across 3 backend nodes
- Majority-based commit logic
- Restarted replica catch-up and rejoin support
- Cluster status visualization
- Event log for connection and failover events
- Replay Mode to reconstruct the canvas from committed log entries
- Cluster Timeline to visualize leader changes and replica recovery
- Docker Compose-based multi-container deployment

## System Architecture

The project consists of five main services:

- `frontend`  
  Browser-based drawing interface with real-time canvas updates, cluster status display, event log, and Replay Mode UI.

- `gateway`  
  Acts as the stable entry point for browser clients. Manages WebSocket connections, discovers the current leader, forwards strokes, and broadcasts committed updates.

- `replica1`, `replica2`, `replica3`  
  Three backend nodes implementing Mini-RAFT-like behavior including leader election, heartbeats, log replication, commit logic, and catch-up synchronization.

## How It Works

### 1. Drawing Flow

When a user draws on the canvas:
1. The frontend captures the stroke segment.
2. The stroke is sent to the gateway through WebSocket.
3. The gateway forwards it to the current leader replica.
4. The leader appends the stroke to its log.
5. The leader replicates the entry to follower replicas.
6. Once a majority acknowledges the entry, it is marked as committed.
7. The gateway broadcasts the committed stroke to all connected clients.
8. Every client renders the same drawing update.

### 2. Leader Election

Each replica starts as a follower. If it stops receiving heartbeats from the leader:
- it becomes a candidate
- increments its term
- votes for itself
- requests votes from peers

If it gets a majority of votes, it becomes the new leader and begins sending heartbeats.

### 3. Failover

If the current leader goes down:
- the remaining replicas detect the missing heartbeat
- a new election begins
- one replica becomes leader in a higher term
- the gateway detects the new leader and routes future strokes to it

This allows the system to continue operating without disconnecting clients.

### 4. Restarted Replica Catch-Up

If a failed replica restarts:
- it rejoins as a follower
- it synchronizes missing log entries from the current leader
- it updates its log and commit index
- it becomes consistent with the cluster again

### 5. Replay Mode

Replay Mode fetches the committed stroke log from the backend and redraws it stroke by stroke on a separate page. This demonstrates that the drawing state is fully recoverable from the replicated log.

### 6. Cluster Timeline

The Cluster Timeline add-on visualizes important backend events such as:
- leader elections
- leader step-downs
- replica failures
- replica rejoins

This makes the distributed behavior of the system easier to understand during demos.

## Tech Stack

### Frontend
- HTML
- CSS
- JavaScript

### Backend
- Python
- FastAPI
- WebSockets
- HTTPX

### Distributed Systems
- Mini-RAFT-inspired consensus model
- leader election
- replicated logs
- majority commit

### DevOps / Deployment
- Docker
- Docker Compose

## Running the Project

From the project root:

```bash
docker compose down
docker compose up --build
```

Open the app in the browser:

```text
http://localhost:3000
```

Useful backend checks:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/leader
curl http://localhost:8000/cluster-status
```

## Failover Testing

To stop the current leader:

```bash
docker compose stop replica1
```

Then check cluster status:

```bash
curl http://localhost:8000/cluster-status
```

To restart the stopped replica:

```bash
docker compose start replica1
```

This demonstrates:
- leader failure
- re-election
- replica rejoin
- log catch-up

## Key Learnings

Through this project, I gained practical experience with:
- distributed consensus concepts
- leader election and quorum-based decision making
- state replication using ordered logs
- failover recovery in multi-node systems
- WebSocket-based real-time communication
- Dockerized multi-service deployment and testing

## Why This Project Matters

Most collaborative apps focus only on the frontend experience. This project goes deeper by showing how real-time collaboration can be made fault tolerant and consistent using distributed systems principles.

Instead of storing only the final canvas, this system stores committed drawing events as replicated log entries. That makes it possible to:
- recover from failures
- keep replicas consistent
- replay history
- visualize consensus behavior

## Future Improvements

- Store exact leader ID per stroke for historical leader-aware replay
- Add a chaos testing control panel to trigger failures from the UI
- Add quorum animations to visualize commit acknowledgement
- Support more replicas and dynamic membership
- Add persistent storage beyond in-memory logs

## Project Summary

This project demonstrates how a real-time collaborative application can be built on top of distributed systems ideas like consensus, replication, failover, and recovery. It combines practical backend reliability with visual frontend observability, making complex system behavior both functional and demo-friendly.
