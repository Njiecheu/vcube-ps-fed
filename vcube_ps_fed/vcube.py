"""VCube virtual hypercube topology and VCube-PS dynamic spanning tree dissemination.

Implements:
  - Exact VCube cluster function c(i, s) and autonomic spanning-tree forwarding
    (Araujo et al., JPDC 2019, Vol. 125, pp. 18-30).
  - Non-oracle periodic VCube heartbeat failure detector (VCUBE_PING / VCUBE_PONG)
    with logarithmic suspicion gossiping across hypercube neighbors.
  - Monotonic state_version gap detection and peer catch-up synchronization
    (VCUBE_SYNC_REQ / VCUBE_SYNC_RESP) to guarantee 100% delivery completeness
    across asynchronous crash-detection windows.
"""

from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from .network import NetworkFaultController, TCPNodeEndpoint


def vcube_dimensions(n: int) -> int:
    """Return d = ceil(log2(n)) for n >= 1."""
    if n <= 1:
        return 0
    return math.ceil(math.log2(n))


def cluster_c(i: int, s: int, n: int) -> List[int]:
    """Compute VCube cluster c(i, s) for node i in [0, n-1] and dimension s in [1, d]."""
    if s < 1:
        return []
    first = i ^ (1 << (s - 1))
    result: List[int] = []
    if first < n:
        result.append(first)
    for k in range(1, s):
        for node in _cluster_c_unfiltered(first, k):
            if node < n:
                result.append(node)
    return result


def _cluster_c_unfiltered(i: int, s: int) -> List[int]:
    first = i ^ (1 << (s - 1))
    res = [first]
    for k in range(1, s):
        res.extend(_cluster_c_unfiltered(first, k))
    return res


def first_correct_in_cluster(i: int, s: int, n: int, correct: Set[int]) -> Optional[int]:
    """Return the first node in c(i, s) that is currently in the correct set."""
    for j in cluster_c(i, s, n):
        if j in correct:
            return j
    return None


def compute_spanning_tree_children(i: int, max_dim: int, n: int, correct: Set[int]) -> List[Tuple[int, int]]:
    """Return list of (child_index, child_max_dim) for node i in VCube spanning tree."""
    children: List[Tuple[int, int]] = []
    for s in range(1, max_dim + 1):
        j = first_correct_in_cluster(i, s, n, correct)
        if j is not None:
            children.append((j, s - 1))
    return children


@dataclass
class CommittedEvent:
    req_id: str
    vehicle_id: str
    seats: int
    remaining: int
    term: int
    log_index: int
    state_version: int
    created_at: float


class VCubeSubscriberNode:
    """Data-plane subscriber with non-oracle VCube heartbeat FD and gap catch-up sync."""

    def __init__(
        self,
        index: int,
        all_node_ids: List[str],
        net: NetworkFaultController,
        initial_capacities: Dict[str, int],
        on_delivered: Optional[Callable[[str, str, float], None]] = None,
        enable_heartbeat_fd: bool = True,
        probe_interval_ms: int = 80,
        suspect_timeout_ms: int = 200,
        control_plane_sync_targets: Optional[List[str]] = None,
    ) -> None:
        self.index = index
        self.node_id = all_node_ids[index]
        self.all_node_ids = all_node_ids
        self.id_to_index: Dict[str, int] = {nid: idx for idx, nid in enumerate(all_node_ids)}
        self.n = len(all_node_ids)
        self.d = vcube_dimensions(self.n)
        self.net = net
        self.on_delivered = on_delivered
        self.control_plane_sync_targets: List[str] = list(control_plane_sync_targets or [])
        self._gap_sync_attempts: int = 0
        self._last_gap_base: int = -1

        # Non-oracle VCube heartbeat failure detector state
        self.enable_heartbeat_fd = enable_heartbeat_fd
        self.probe_interval_sec = probe_interval_ms / 1000.0
        self.suspect_timeout_sec = suspect_timeout_ms / 1000.0
        self.suspected: Set[int] = set()
        self._last_heard: Dict[int, float] = {}
        self._probe_sent_at: Dict[int, float] = {}
        self._running = False
        self._fd_task: Optional[asyncio.Task[Any]] = None

        # Local view of committed vehicle inventory + bounded history for peer catch-up
        self.capacities: Dict[str, int] = dict(initial_capacities)
        self.remaining: Dict[str, int] = dict(initial_capacities)
        self.applied_version: int = 0
        self.applied_log_index: int = 0
        self.applied_term: int = 0
        self.pending_by_version: Dict[int, Dict[str, Any]] = {}
        self.event_history: Dict[int, Dict[str, Any]] = {}
        self.seen_events: Set[str] = set()
        self.delivered_count: int = 0
        self.sync_requests_sent: int = 0
        self.sync_events_recovered: int = 0
        self._last_sync_req_at: float = 0.0

        # Causal-only mode (C1) state
        self.causal_allocated: Dict[str, int] = {v: 0 for v in initial_capacities}
        self.causal_accepted_reqs: Set[str] = set()

        self.endpoint = TCPNodeEndpoint(self.node_id, "data", net, self._on_message)

    async def start(self) -> None:
        await self.endpoint.start()
        self._running = True
        now = time.perf_counter()
        for idx in range(self.n):
            self._last_heard[idx] = now
        if self.enable_heartbeat_fd and self.n > 1:
            self._fd_task = asyncio.create_task(self._heartbeat_fd_loop())

    async def stop(self) -> None:
        self._running = False
        if self._fd_task is not None:
            self._fd_task.cancel()
            await asyncio.gather(self._fd_task, return_exceptions=True)
            self._fd_task = None
        await self.endpoint.stop()

    def _current_correct_indices(self) -> Set[int]:
        """Strictly local, non-oracle failure detector view."""
        return {idx for idx in range(self.n) if idx not in self.suspected}

    async def _heartbeat_fd_loop(self) -> None:
        """Periodic VCube hypercube monitoring: round-robin 1 dimension s per tick (O(1) probes/tick)."""
        await asyncio.sleep((self.index % 11) * 0.007)
        tick = 0
        while self._running:
            await asyncio.sleep(self.probe_interval_sec)
            if self.net.is_crashed(self.node_id):
                continue
            now = time.perf_counter()

            # Check for probe timeouts on previously probed neighbors
            for target_idx, sent_t in list(self._probe_sent_at.items()):
                last_ok = self._last_heard.get(target_idx, 0.0)
                if last_ok < sent_t and (now - sent_t) >= self.suspect_timeout_sec:
                    self.suspected.add(target_idx)
                    self._probe_sent_at.pop(target_idx, None)

            # Probe first non-suspected peer in dimension s = (tick % d) + 1 (true VCube round-robin)
            s = (tick % max(1, self.d)) + 1
            tick += 1
            correct = self._current_correct_indices()
            j = first_correct_in_cluster(self.index, s, self.n, correct)
            if j is not None and j != self.index:
                ping = {
                    "type": "VCUBE_PING",
                    "from_idx": self.index,
                    "suspected": sorted(self.suspected),
                    "applied_version": self.applied_version,
                }
                if j not in self._probe_sent_at:
                    self._probe_sent_at[j] = now
                await self.endpoint.send(self.all_node_ids[j], ping, pad_payload=False)

            # If a higher version is buffered behind a persistent gap, trigger catch-up (with control-plane fallback)
            if self.pending_by_version:
                highest_pending = max(self.pending_by_version.keys())
                peer_target = self.all_node_ids[j] if (j is not None and j != self.index) else ""
                await self._maybe_request_sync(peer_target, highest_pending)

    async def _on_message(self, msg: Dict[str, Any]) -> None:
        mtype = msg.get("type")
        if mtype == "VCUBE_COMMIT_EVENT":
            await self._handle_commit_event(msg)
        elif mtype == "UNICAST_COMMIT_EVENT":
            self._apply_commit_event(msg)
        elif mtype == "CAUSAL_EVENT":
            await self._handle_causal_event(msg)
        elif mtype == "VCUBE_PING":
            await self._handle_ping(msg)
        elif mtype == "VCUBE_PONG":
            await self._handle_pong(msg)
        elif mtype == "VCUBE_SYNC_REQ":
            await self._handle_sync_req(msg)
        elif mtype == "VCUBE_SYNC_RESP":
            self._handle_sync_resp(msg)

    async def _handle_ping(self, msg: Dict[str, Any]) -> None:
        src_idx = int(msg["from_idx"])
        now = time.perf_counter()
        self._last_heard[src_idx] = now
        self.suspected.discard(src_idx)
        self._probe_sent_at.pop(src_idx, None)

        # Gossip suspicion updates from peer (never suspect self or recently heard live peers)
        for s_idx in msg.get("suspected", []):
            if s_idx != self.index and (now - self._last_heard.get(s_idx, 0.0)) >= self.suspect_timeout_sec * 0.75:
                self.suspected.add(int(s_idx))

        # Reply with PONG carrying our suspected view and applied_version
        pong = {
            "type": "VCUBE_PONG",
            "from_idx": self.index,
            "suspected": sorted(self.suspected),
            "applied_version": self.applied_version,
        }
        await self.endpoint.send(msg["src"], pong, pad_payload=False)

        # If peer is ahead in state_version, request missing committed events
        peer_ver = int(msg.get("applied_version", 0))
        if peer_ver > self.applied_version:
            await self._maybe_request_sync(msg["src"], peer_ver)

    async def _handle_pong(self, msg: Dict[str, Any]) -> None:
        src_idx = int(msg["from_idx"])
        now = time.perf_counter()
        self._last_heard[src_idx] = now
        self.suspected.discard(src_idx)
        self._probe_sent_at.pop(src_idx, None)

        for s_idx in msg.get("suspected", []):
            if s_idx != self.index and (now - self._last_heard.get(s_idx, 0.0)) >= self.suspect_timeout_sec * 0.75:
                self.suspected.add(int(s_idx))

        peer_ver = int(msg.get("applied_version", 0))
        if peer_ver > self.applied_version:
            await self._maybe_request_sync(msg["src"], peer_ver)

    async def _maybe_request_sync(self, peer_id: str, target_ver: int) -> None:
        now = time.perf_counter()
        if (now - self._last_sync_req_at) < 0.04:
            return
        self._last_sync_req_at = now
        self.sync_requests_sent += 1
        if self._last_gap_base != self.applied_version:
            self._last_gap_base = self.applied_version
            self._gap_sync_attempts = 0
        self._gap_sync_attempts += 1

        req = {
            "type": "VCUBE_SYNC_REQ",
            "from_version": self.applied_version + 1,
            "to_version": target_ver,
        }
        # Fall back to the Raft control plane if peer sync did not resolve the gap (or no live peer is available)
        if self.control_plane_sync_targets and (not peer_id or self._gap_sync_attempts >= 2):
            await asyncio.gather(
                *(self.endpoint.send(cid, req, pad_payload=False) for cid in self.control_plane_sync_targets)
            )
            return
        if peer_id:
            await self.endpoint.send(peer_id, req, pad_payload=False)

    async def _handle_sync_req(self, msg: Dict[str, Any]) -> None:
        from_v = int(msg["from_version"])
        to_v = int(msg["to_version"])
        events = [
            self.event_history[v]
            for v in range(from_v, min(to_v, self.applied_version) + 1)
            if v in self.event_history
        ]
        if events:
            await self.endpoint.send(
                msg["src"],
                {"type": "VCUBE_SYNC_RESP", "events": events[:64]},
                pad_payload=False,
            )

    def _handle_sync_resp(self, msg: Dict[str, Any]) -> None:
        for ev in msg.get("events", []):
            ver = int(ev["state_version"])
            if ver > self.applied_version and ver not in self.event_history:
                self.sync_events_recovered += 1
            self._apply_commit_event(ev)

    async def _handle_commit_event(self, msg: Dict[str, Any]) -> None:
        # If handed off directly from Raft control plane, immediately ACK root receipt
        if msg.get("ack_to"):
            await self.endpoint.send(
                msg["ack_to"],
                {
                    "type": "VCUBE_ROOT_ACK",
                    "req_id": msg["req_id"],
                    "root_idx": self.index,
                    "state_version": int(msg.get("state_version", 0)),
                },
                pad_payload=False,
            )

        ev_id = msg["req_id"]
        if ev_id in self.seen_events:
            return
        self.seen_events.add(ev_id)

        # Forward along dynamic VCube spanning tree using strictly local non-oracle FD view
        max_dim = int(msg.get("max_dim", 0))
        if max_dim > 0:
            correct = self._current_correct_indices()
            children = compute_spanning_tree_children(self.index, max_dim, self.n, correct)
            if children:
                coros = []
                for child_idx, child_dim in children:
                    fwd = {
                        "type": "VCUBE_COMMIT_EVENT",
                        "req_id": msg["req_id"],
                        "vehicle_id": msg["vehicle_id"],
                        "seats": msg["seats"],
                        "remaining": msg["remaining"],
                        "term": msg["term"],
                        "log_index": msg["log_index"],
                        "state_version": msg["state_version"],
                        "max_dim": child_dim,
                    }
                    coros.append(self.endpoint.send(self.all_node_ids[child_idx], fwd, pad_payload=True))
                await asyncio.gather(*coros)

        src = msg.get("src", "")
        self._apply_commit_event(msg)

        # If a gap exists (e.g. earlier event lost while an upstream router crashed), pull missing versions
        ver = int(msg["state_version"])
        if ver > self.applied_version and src in self.id_to_index:
            await self._maybe_request_sync(src, ver)

    def _apply_commit_event(self, msg: Dict[str, Any]) -> None:
        """Apply committed update in exact monotonic state_version order tagged by (term, log_index)."""
        ver = int(msg["state_version"])
        clean_ev = {
            "req_id": msg["req_id"],
            "vehicle_id": msg["vehicle_id"],
            "seats": int(msg["seats"]),
            "remaining": int(msg["remaining"]),
            "term": int(msg["term"]),
            "log_index": int(msg["log_index"]),
            "state_version": ver,
        }
        self.event_history[ver] = clean_ev
        if ver <= self.applied_version:
            return
        self.pending_by_version[ver] = clean_ev

        # Drain contiguous committed state versions
        while (self.applied_version + 1) in self.pending_by_version:
            nxt = self.pending_by_version.pop(self.applied_version + 1)
            self.applied_version += 1
            self.applied_log_index = max(self.applied_log_index, int(nxt["log_index"]))
            self.applied_term = max(self.applied_term, int(nxt["term"]))
            self.remaining[nxt["vehicle_id"]] = int(nxt["remaining"])
            self.delivered_count += 1
            if self.on_delivered is not None:
                self.on_delivered(self.node_id, nxt["req_id"], time.perf_counter())

    async def originate_causal_reservation(self, req_id: str, vehicle_id: str, seats: int) -> Tuple[bool, int]:
        """C1 baseline: validate against LOCAL view only (no consensus), then broadcast via VCube-PS."""
        if self.net.is_crashed(self.node_id):
            return False, -1
        if req_id in self.causal_accepted_reqs:
            return True, self.capacities[vehicle_id] - self.causal_allocated[vehicle_id]

        rem = self.capacities[vehicle_id] - self.causal_allocated[vehicle_id]
        if rem < seats:
            return False, rem

        self.causal_allocated[vehicle_id] += seats
        self.causal_accepted_reqs.add(req_id)
        self.seen_events.add(req_id)
        self.delivered_count += 1
        if self.on_delivered is not None:
            self.on_delivered(self.node_id, req_id, time.perf_counter())

        correct = self._current_correct_indices()
        children = compute_spanning_tree_children(self.index, self.d, self.n, correct)
        if children:
            coros = []
            for child_idx, child_dim in children:
                ev = {
                    "type": "CAUSAL_EVENT",
                    "req_id": req_id,
                    "vehicle_id": vehicle_id,
                    "seats": seats,
                    "origin": self.index,
                    "max_dim": child_dim,
                }
                coros.append(self.endpoint.send(self.all_node_ids[child_idx], ev, pad_payload=True))
            await asyncio.gather(*coros)
        return True, self.capacities[vehicle_id] - self.causal_allocated[vehicle_id]

    async def _handle_causal_event(self, msg: Dict[str, Any]) -> None:
        ev_id = msg["req_id"]
        if ev_id in self.seen_events:
            return
        self.seen_events.add(ev_id)

        max_dim = int(msg.get("max_dim", 0))
        if max_dim > 0:
            correct = self._current_correct_indices()
            children = compute_spanning_tree_children(self.index, max_dim, self.n, correct)
            if children:
                coros = []
                for child_idx, child_dim in children:
                    fwd = {
                        "type": "CAUSAL_EVENT",
                        "req_id": ev_id,
                        "vehicle_id": msg["vehicle_id"],
                        "seats": msg["seats"],
                        "origin": msg["origin"],
                        "max_dim": child_dim,
                    }
                    coros.append(self.endpoint.send(self.all_node_ids[child_idx], fwd, pad_payload=True))
                await asyncio.gather(*coros)

        if ev_id not in self.causal_accepted_reqs:
            self.causal_accepted_reqs.add(ev_id)
            self.causal_allocated[msg["vehicle_id"]] += int(msg["seats"])
            self.delivered_count += 1
            if self.on_delivered is not None:
                self.on_delivered(self.node_id, ev_id, time.perf_counter())

    def read_local_inventory(self, vehicle_id: str) -> Dict[str, Any]:
        return {
            "vehicle_id": vehicle_id,
            "remaining": self.remaining.get(vehicle_id, 0),
            "applied_term": self.applied_term,
            "applied_log_index": self.applied_log_index,
            "applied_version": self.applied_version,
        }
