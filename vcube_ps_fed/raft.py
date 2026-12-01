"""Real Raft consensus control plane with idempotent reservation state machine and optional SQLite WAL."""

from __future__ import annotations

import asyncio
import json
import os
import random
import sqlite3
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from .network import NetworkFaultController, TCPNodeEndpoint


@dataclass
class LogEntry:
    term: int
    index: int
    command: Dict[str, Any]


@dataclass
class ReservationResult:
    status: str          # "COMMITTED" | "REJECTED_CAPACITY" | "NO_QUORUM" | "NOT_LEADER"
    req_id: str
    vehicle_id: str
    seats: int
    remaining: int = -1
    term: int = 0
    log_index: int = 0
    state_version: int = 0
    leader_hint: Optional[str] = None
    duplicate: bool = False


CommitCallback = Callable[["RaftNode", LogEntry, ReservationResult], Awaitable[None]]


class RaftNode:
    """Single Raft replica in the k-node Control Plane."""

    def __init__(
        self,
        node_id: str,
        peers: List[str],
        net: NetworkFaultController,
        initial_capacities: Dict[str, int],
        on_commit: Optional[CommitCallback] = None,
        wal_path: Optional[str] = None,
        election_timeout_ms: Tuple[int, int] = (120, 240),
        heartbeat_ms: int = 35,
        seed: int = 0,
    ) -> None:
        self.node_id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.cluster_size = len(peers)
        self.quorum = (self.cluster_size // 2) + 1
        self.net = net
        self.on_commit = on_commit
        self.election_timeout_ms = election_timeout_ms
        self.heartbeat_sec = heartbeat_ms / 1000.0
        self.rng = random.Random(seed + hash(node_id) % 10000)

        # Persistent Raft state
        self.current_term: int = 0
        self.voted_for: Optional[str] = None
        self.log: List[LogEntry] = []  # 1-indexed externally; index i is self.log[i-1]

        # Optional durable SQLite WAL (persists log entries + current_term/voted_for metadata)
        self._wal_conn: Optional[sqlite3.Connection] = None
        if wal_path:
            os.makedirs(os.path.dirname(wal_path), exist_ok=True)
            self._wal_conn = sqlite3.connect(wal_path)
            self._wal_conn.execute("PRAGMA journal_mode=WAL;")
            self._wal_conn.execute("PRAGMA synchronous=NORMAL;")
            self._wal_conn.execute(
                "CREATE TABLE IF NOT EXISTS raft_log (idx INTEGER PRIMARY KEY, term INTEGER, cmd TEXT)"
            )
            self._wal_conn.execute(
                "CREATE TABLE IF NOT EXISTS raft_meta (key TEXT PRIMARY KEY, val TEXT)"
            )
            self._wal_conn.commit()
            self._load_from_wal()

        # Volatile Raft state
        self.state: str = "FOLLOWER"  # FOLLOWER | CANDIDATE | LEADER
        self.leader_id: Optional[str] = None
        self.commit_index: int = 0
        self.last_applied: int = 0

        # Leader-only volatile state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        self.votes_received: set[str] = set()
        self.last_ack_from: Dict[str, float] = {}

        # Reservation State Machine (linearizable committed state + idempotency table)
        self.capacities: Dict[str, int] = dict(initial_capacities)
        self.allocated: Dict[str, int] = {v: 0 for v in initial_capacities}
        self.state_version: int = 0
        self.idempotency_cache: Dict[str, ReservationResult] = {}
        self.committed_events_by_version: Dict[int, Dict[str, Any]] = {}
        self.committed_results_by_version: Dict[int, Tuple[LogEntry, ReservationResult]] = {}
        self.last_acked_version: int = 0

        # Pending client futures keyed by log index
        self._pending_futures: Dict[int, asyncio.Future[ReservationResult]] = {}
        self._root_ack_futures: Dict[str, asyncio.Future[int]] = {}
        self._last_heartbeat_recv: float = time.perf_counter()
        self._leader_quorum_active: bool = False
        self._running = False
        self._bg_tasks: List[asyncio.Task[Any]] = []
        self._apply_lock = asyncio.Lock()
        self._leader_elected_at: float = 0.0

        self.endpoint = TCPNodeEndpoint(self.node_id, "control", net, self._on_message)

    def _last_log_index(self) -> int:
        return len(self.log)

    def _last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _term_at(self, idx: int) -> int:
        if idx <= 0 or idx > len(self.log):
            return 0
        return self.log[idx - 1].term

    async def start(self) -> None:
        await self.endpoint.start()
        self._running = True
        self._last_heartbeat_recv = time.perf_counter()
        self._bg_tasks.append(asyncio.create_task(self._election_loop()))
        self._bg_tasks.append(asyncio.create_task(self._heartbeat_loop()))

    async def stop(self) -> None:
        self._running = False
        for t in self._bg_tasks:
            t.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()
        for fut in list(self._pending_futures.values()):
            if not fut.done():
                fut.cancel()
        self._pending_futures.clear()
        await self.endpoint.stop()
        if self._wal_conn is not None:
            self._wal_conn.close()
            self._wal_conn = None

    def _next_election_timeout(self) -> float:
        lo, hi = self.election_timeout_ms
        return self.rng.uniform(lo, hi) / 1000.0

    def _has_active_quorum(self) -> bool:
        if self.net.is_crashed(self.node_id):
            return False
        now = time.perf_counter()
        lease_window = max(0.12, self.heartbeat_sec * 3.5)
        if self.state == "LEADER":
            alive = 1 + sum(1 for p in self.peers if (now - self.last_ack_from.get(p, 0.0)) < lease_window)
            return alive >= self.quorum
        return (
            self.leader_id is not None
            and self._leader_quorum_active
            and (now - self._last_heartbeat_recv) < lease_window
        )

    async def _election_loop(self) -> None:
        timeout = self._next_election_timeout()
        while self._running:
            await asyncio.sleep(0.015)
            if self.net.is_crashed(self.node_id):
                self._last_heartbeat_recv = time.perf_counter()
                continue
            if self.state == "LEADER":
                # Step down promptly if we lost contact with a majority quorum
                now = time.perf_counter()
                if (now - self._leader_elected_at) > (self.election_timeout_ms[1] / 1000.0):
                    if not self._has_active_quorum():
                        self._step_down(self.current_term)
                continue
            if (time.perf_counter() - self._last_heartbeat_recv) >= timeout:
                await self._start_election()
                timeout = self._next_election_timeout()

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self.heartbeat_sec)
            if self.state == "LEADER" and not self.net.is_crashed(self.node_id):
                await self._broadcast_append_entries()

    def _step_down(self, new_term: int) -> None:
        was_leader = self.state == "LEADER"
        if new_term > self.current_term:
            self.current_term = new_term
            self.voted_for = None
            self._persist_meta()
        self.state = "FOLLOWER"
        if was_leader:
            for idx, fut in list(self._pending_futures.items()):
                if not fut.done():
                    fut.set_result(
                        ReservationResult(
                            status="NO_QUORUM",
                            req_id="",
                            vehicle_id="",
                            seats=0,
                            term=self.current_term,
                        )
                    )
            self._pending_futures.clear()

    async def _start_election(self) -> None:
        self.current_term += 1
        self.state = "CANDIDATE"
        self.voted_for = self.node_id
        self._persist_meta()
        self.leader_id = None
        self.votes_received = {self.node_id}
        self._last_heartbeat_recv = time.perf_counter()

        req = {
            "type": "REQUEST_VOTE",
            "term": self.current_term,
            "candidate_id": self.node_id,
            "last_log_index": self._last_log_index(),
            "last_log_term": self._last_log_term(),
        }
        await asyncio.gather(*(self.endpoint.send(p, req) for p in self.peers))

    async def _become_leader(self) -> None:
        self.state = "LEADER"
        self.leader_id = self.node_id
        now = time.perf_counter()
        self._last_heartbeat_recv = now
        self._leader_elected_at = now
        next_idx = self._last_log_index() + 1
        for p in self.peers:
            self.next_index[p] = next_idx
            self.match_index[p] = 0
            self.last_ack_from[p] = now
        await self._broadcast_append_entries()
        # Idempotently replay any already-committed versions not yet acknowledged by the data plane
        if self.on_commit is not None and self.state_version > self.last_acked_version:
            for ver in range(self.last_acked_version + 1, self.state_version + 1):
                pair = self.committed_results_by_version.get(ver)
                if pair is not None:
                    await self.on_commit(self, pair[0], pair[1])

    async def _broadcast_append_entries(self) -> None:
        await asyncio.gather(*(self._send_append_entries(p) for p in self.peers))

    async def _send_append_entries(self, peer: str) -> None:
        if self.state != "LEADER":
            return
        ni = self.next_index.get(peer, self._last_log_index() + 1)
        prev_idx = ni - 1
        prev_term = self._term_at(prev_idx)
        entries = [
            {"term": e.term, "index": e.index, "command": e.command}
            for e in self.log[prev_idx:prev_idx + 128]
        ]
        msg = {
            "type": "APPEND_ENTRIES",
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": prev_idx,
            "prev_log_term": prev_term,
            "entries": entries,
            "leader_commit": self.commit_index,
            "leader_acked_ver": self.last_acked_version,
            "quorum_active": self._has_active_quorum(),
        }
        await self.endpoint.send(peer, msg)

    async def _on_message(self, msg: Dict[str, Any]) -> None:
        mtype = msg.get("type")
        if mtype == "REQUEST_VOTE":
            await self._handle_request_vote(msg)
        elif mtype == "REQUEST_VOTE_RESP":
            await self._handle_request_vote_resp(msg)
        elif mtype == "APPEND_ENTRIES":
            await self._handle_append_entries(msg)
        elif mtype == "APPEND_ENTRIES_RESP":
            await self._handle_append_entries_resp(msg)
        elif mtype == "VCUBE_ROOT_ACK":
            rid = msg.get("req_id", "")
            acked_ver = int(msg.get("state_version", 0))
            if acked_ver > self.last_acked_version:
                self.last_acked_version = acked_ver
            fut = self._root_ack_futures.pop(rid, None)
            if fut is not None and not fut.done():
                fut.set_result(int(msg.get("root_idx", -1)))
        elif mtype == "VCUBE_SYNC_REQ":
            await self._handle_control_sync_req(msg)

    async def _handle_control_sync_req(self, msg: Dict[str, Any]) -> None:
        """Control-plane fallback sync: serve missing committed versions to lagging data-plane subscribers."""
        if self.state != "LEADER" or self.net.is_crashed(self.node_id):
            return
        from_v = int(msg.get("from_version", 1))
        to_v = int(msg.get("to_version", self.state_version))
        hi = min(max(to_v, from_v), self.state_version)
        events = [
            self.committed_events_by_version[v]
            for v in range(from_v, hi + 1)
            if v in self.committed_events_by_version
        ]
        if events:
            await self.endpoint.send(
                msg["src"],
                {"type": "VCUBE_SYNC_RESP", "events": events[:64]},
                pad_payload=False,
            )

    async def _handle_request_vote(self, msg: Dict[str, Any]) -> None:
        term = int(msg["term"])
        cand = msg["candidate_id"]
        if term > self.current_term:
            self._step_down(term)
        grant = False
        if term == self.current_term and (self.voted_for is None or self.voted_for == cand):
            c_last_term = int(msg["last_log_term"])
            c_last_idx = int(msg["last_log_index"])
            my_last_term = self._last_log_term()
            my_last_idx = self._last_log_index()
            up_to_date = (c_last_term > my_last_term) or (c_last_term == my_last_term and c_last_idx >= my_last_idx)
            if up_to_date:
                self.voted_for = cand
                self._persist_meta()
                self._last_heartbeat_recv = time.perf_counter()
                grant = True
        await self.endpoint.send(
            cand,
            {"type": "REQUEST_VOTE_RESP", "term": self.current_term, "vote_granted": grant},
        )

    async def _handle_request_vote_resp(self, msg: Dict[str, Any]) -> None:
        term = int(msg["term"])
        if term > self.current_term:
            self._step_down(term)
            return
        if self.state != "CANDIDATE" or term != self.current_term:
            return
        if msg.get("vote_granted"):
            self.votes_received.add(msg["src"])
            if len(self.votes_received) >= self.quorum:
                await self._become_leader()

    async def _handle_append_entries(self, msg: Dict[str, Any]) -> None:
        term = int(msg["term"])
        leader = msg["leader_id"]
        if term < self.current_term:
            await self.endpoint.send(
                leader,
                {"type": "APPEND_ENTRIES_RESP", "term": self.current_term, "success": False, "match_index": 0},
            )
            return
        if term > self.current_term or self.state != "FOLLOWER":
            self._step_down(term)
        self.leader_id = leader
        self._leader_quorum_active = bool(msg.get("quorum_active", True))
        leader_acked_ver = int(msg.get("leader_acked_ver", 0))
        if leader_acked_ver > self.last_acked_version:
            self.last_acked_version = leader_acked_ver
        self._last_heartbeat_recv = time.perf_counter()

        prev_idx = int(msg["prev_log_index"])
        prev_term = int(msg["prev_log_term"])
        if prev_idx > len(self.log) or (prev_idx > 0 and self._term_at(prev_idx) != prev_term):
            await self.endpoint.send(
                leader,
                {"type": "APPEND_ENTRIES_RESP", "term": self.current_term, "success": False, "match_index": len(self.log)},
            )
            return

        # Append/overwrite conflicting entries
        entries = msg.get("entries", [])
        for raw_e in entries:
            e = LogEntry(term=int(raw_e["term"]), index=int(raw_e["index"]), command=raw_e["command"])
            if e.index <= len(self.log):
                if self.log[e.index - 1].term != e.term:
                    self.log = self.log[: e.index - 1]
                    self._truncate_wal_from(e.index)
                    self.log.append(e)
                    self._persist_entry(e)
            else:
                self.log.append(e)
                self._persist_entry(e)

        leader_commit = int(msg["leader_commit"])
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log))
            await self._apply_committed()

        await self.endpoint.send(
            leader,
            {
                "type": "APPEND_ENTRIES_RESP",
                "term": self.current_term,
                "success": True,
                "match_index": len(self.log),
            },
        )

    async def _handle_append_entries_resp(self, msg: Dict[str, Any]) -> None:
        term = int(msg["term"])
        peer = msg["src"]
        if term > self.current_term:
            self._step_down(term)
            return
        if self.state != "LEADER" or term != self.current_term:
            return
        self.last_ack_from[peer] = time.perf_counter()
        if msg.get("success"):
            m_idx = int(msg["match_index"])
            if m_idx > self.match_index.get(peer, 0):
                self.match_index[peer] = m_idx
                self.next_index[peer] = m_idx + 1
            await self._advance_commit_index()
        else:
            self.next_index[peer] = max(1, self.next_index.get(peer, 1) - 1)
            await self._send_append_entries(peer)

    async def _advance_commit_index(self) -> None:
        if self.state != "LEADER":
            return
        # Check highest index replicated on a quorum in current_term
        indices = sorted([len(self.log)] + [self.match_index.get(p, 0) for p in self.peers], reverse=True)
        candidate_commit = indices[self.quorum - 1]
        if candidate_commit > self.commit_index and self._term_at(candidate_commit) == self.current_term:
            self.commit_index = candidate_commit
            await self._apply_committed()

    def _load_from_wal(self) -> None:
        """Reload persisted current_term, voted_for, and replicated log entries on crash-recovery restart."""
        if self._wal_conn is None:
            return
        cur = self._wal_conn.execute("SELECT key, val FROM raft_meta")
        meta = dict(cur.fetchall())
        if "current_term" in meta:
            self.current_term = int(meta["current_term"])
        if "voted_for" in meta:
            self.voted_for = meta["voted_for"] or None
        cur = self._wal_conn.execute("SELECT idx, term, cmd FROM raft_log ORDER BY idx ASC")
        self.log = [
            LogEntry(term=int(term), index=int(idx), command=json.loads(cmd))
            for idx, term, cmd in cur.fetchall()
        ]

    def _persist_meta(self) -> None:
        if self._wal_conn is not None:
            self._wal_conn.execute(
                "INSERT OR REPLACE INTO raft_meta (key, val) VALUES ('current_term', ?)",
                (str(self.current_term),),
            )
            self._wal_conn.execute(
                "INSERT OR REPLACE INTO raft_meta (key, val) VALUES ('voted_for', ?)",
                (self.voted_for or "",),
            )
            self._wal_conn.commit()

    def _truncate_wal_from(self, start_idx: int) -> None:
        if self._wal_conn is not None:
            self._wal_conn.execute("DELETE FROM raft_log WHERE idx >= ?", (start_idx,))
            self._wal_conn.commit()

    def _persist_entry(self, entry: LogEntry) -> None:
        if self._wal_conn is not None:
            self._wal_conn.execute(
                "INSERT OR REPLACE INTO raft_log (idx, term, cmd) VALUES (?, ?, ?)",
                (entry.index, entry.term, json.dumps(entry.command)),
            )
            self._wal_conn.commit()

    async def _apply_committed(self) -> None:
        async with self._apply_lock:
            while self.last_applied < self.commit_index:
                self.last_applied += 1
                entry = self.log[self.last_applied - 1]
                res = self._apply_command(entry)
                fut = self._pending_futures.pop(entry.index, None)
                if fut is not None and not fut.done():
                    fut.set_result(res)
                if self.state == "LEADER" and self.on_commit is not None and res.status == "COMMITTED" and not res.duplicate:
                    await self.on_commit(self, entry, res)

    def _apply_command(self, entry: LogEntry) -> ReservationResult:
        cmd = entry.command
        req_id = cmd["req_id"]
        vehicle_id = cmd["vehicle_id"]
        seats = int(cmd["seats"])

        # Idempotence check (safe against client/gateway retries)
        if req_id in self.idempotency_cache:
            cached = self.idempotency_cache[req_id]
            return ReservationResult(
                status=cached.status,
                req_id=req_id,
                vehicle_id=vehicle_id,
                seats=seats,
                remaining=cached.remaining,
                term=cached.term,
                log_index=cached.log_index,
                state_version=cached.state_version,
                duplicate=True,
            )

        cap = self.capacities[vehicle_id]
        alloc = self.allocated[vehicle_id]
        if alloc + seats <= cap:
            self.allocated[vehicle_id] = alloc + seats
            self.state_version += 1
            rem = cap - self.allocated[vehicle_id]
            res = ReservationResult(
                status="COMMITTED",
                req_id=req_id,
                vehicle_id=vehicle_id,
                seats=seats,
                remaining=rem,
                term=entry.term,
                log_index=entry.index,
                state_version=self.state_version,
            )
            self.committed_events_by_version[self.state_version] = {
                "req_id": req_id,
                "vehicle_id": vehicle_id,
                "seats": seats,
                "remaining": rem,
                "term": entry.term,
                "log_index": entry.index,
                "state_version": self.state_version,
            }
            self.committed_results_by_version[self.state_version] = (entry, res)
        else:
            res = ReservationResult(
                status="REJECTED_CAPACITY",
                req_id=req_id,
                vehicle_id=vehicle_id,
                seats=seats,
                remaining=cap - alloc,
                term=entry.term,
                log_index=entry.index,
                state_version=self.state_version,
            )
        self.idempotency_cache[req_id] = res
        return res

    async def propose_reservation(
        self,
        req_id: str,
        vehicle_id: str,
        seats: int,
        timeout_sec: float = 0.6,
    ) -> ReservationResult:
        """Linearizable reservation write on the Raft leader."""
        if self.net.is_crashed(self.node_id):
            return ReservationResult("NO_QUORUM", req_id, vehicle_id, seats)
        if self.state != "LEADER":
            return ReservationResult(
                "NOT_LEADER", req_id, vehicle_id, seats, leader_hint=self.leader_id
            )

        # Fast-path idempotency for already committed duplicate request
        if req_id in self.idempotency_cache:
            cached = self.idempotency_cache[req_id]
            return ReservationResult(
                status=cached.status,
                req_id=req_id,
                vehicle_id=vehicle_id,
                seats=seats,
                remaining=cached.remaining,
                term=cached.term,
                log_index=cached.log_index,
                state_version=cached.state_version,
                duplicate=True,
            )

        entry = LogEntry(
            term=self.current_term,
            index=len(self.log) + 1,
            command={"req_id": req_id, "vehicle_id": vehicle_id, "seats": seats},
        )
        self.log.append(entry)
        self._persist_entry(entry)

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[ReservationResult] = loop.create_future()
        self._pending_futures[entry.index] = fut

        # Trigger immediate replication
        await self._broadcast_append_entries()

        try:
            return await asyncio.wait_for(fut, timeout=timeout_sec)
        except asyncio.TimeoutError:
            self._pending_futures.pop(entry.index, None)
            return ReservationResult("NO_QUORUM", req_id, vehicle_id, seats, term=self.current_term)

    def read_committed_local(self, vehicle_id: str) -> Dict[str, Any]:
        """Read latest locally committed state (available even without quorum, flagged stale if no quorum)."""
        return {
            "vehicle_id": vehicle_id,
            "remaining": self.capacities[vehicle_id] - self.allocated[vehicle_id],
            "allocated": self.allocated[vehicle_id],
            "commit_index": self.commit_index,
            "term": self.current_term,
            "stale_possible": not self._has_active_quorum(),
        }


class RaftCluster:
    """Manages a k-node Raft Control Plane."""

    def __init__(
        self,
        k: int,
        net: NetworkFaultController,
        initial_capacities: Dict[str, int],
        on_commit: Optional[CommitCallback] = None,
        wal_dir: Optional[str] = None,
        seed: int = 42,
    ) -> None:
        self.node_ids = [f"raft-{i}" for i in range(k)]
        self.nodes: Dict[str, RaftNode] = {}
        for idx, nid in enumerate(self.node_ids):
            wal_path = os.path.join(wal_dir, f"{nid}.db") if wal_dir else None
            self.nodes[nid] = RaftNode(
                node_id=nid,
                peers=self.node_ids,
                net=net,
                initial_capacities=initial_capacities,
                on_commit=on_commit,
                wal_path=wal_path,
                seed=seed + idx * 17,
            )
        self.net = net

    async def start(self) -> None:
        await asyncio.gather(*(n.start() for n in self.nodes.values()))

    async def stop(self) -> None:
        await asyncio.gather(*(n.stop() for n in self.nodes.values()))

    def get_leader(self, subset: Optional[List[str]] = None) -> Optional[RaftNode]:
        candidates = [self.nodes[nid] for nid in (subset or self.node_ids)]
        leaders = [n for n in candidates if n.state == "LEADER" and not self.net.is_crashed(n.node_id)]
        if not leaders:
            return None
        return max(leaders, key=lambda n: n.current_term)

    async def wait_for_leader(self, timeout_sec: float = 3.0, subset: Optional[List[str]] = None) -> Optional[RaftNode]:
        deadline = time.perf_counter() + timeout_sec
        while time.perf_counter() < deadline:
            ldr = self.get_leader(subset=subset)
            if ldr is not None:
                return ldr
            await asyncio.sleep(0.02)
        return None

    async def submit(
        self,
        req_id: str,
        vehicle_id: str,
        seats: int,
        timeout_sec: float = 0.6,
        target_subset: Optional[List[str]] = None,
    ) -> ReservationResult:
        """Gateway forwarding: route write to active leader within target_subset (or full cluster)."""
        deadline = time.perf_counter() + timeout_sec
        while time.perf_counter() < deadline:
            ldr = self.get_leader(subset=target_subset)
            if ldr is None:
                await asyncio.sleep(0.02)
                continue
            rem = max(0.05, deadline - time.perf_counter())
            res = await ldr.propose_reservation(req_id, vehicle_id, seats, timeout_sec=rem)
            if res.status != "NOT_LEADER":
                return res
            await asyncio.sleep(0.01)
        return ReservationResult("NO_QUORUM", req_id, vehicle_id, seats)
