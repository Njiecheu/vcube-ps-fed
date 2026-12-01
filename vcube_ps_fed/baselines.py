"""All 5 experimental system configurations sharing the exact same TCP network and workload model:

  C1: VCube-PS Only (causal dissemination, no consensus)
  C2: Raft + Unicast (k-node Raft leader pushes O(N) unicast updates to N subscribers)
  C3: Raft + Central Broker (k-node Raft publishes to 1 central broker that fans out O(N) to N subscribers)
  C4: VCube-AB (Unified Leaderless Hierarchical Atomic Broadcast over VCube across all N nodes,
                inspired by Ruchel et al., LADC 2022)
  C5: VCube-PS-Fed (Proposed hybrid: k-node Raft Control Plane + N-node VCube-PS Data Plane)
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

from .network import NetworkConfig, NetworkFaultController, TCPNodeEndpoint
from .raft import LogEntry, RaftCluster, RaftNode, ReservationResult
from .vcube import (
    VCubeSubscriberNode,
    compute_spanning_tree_children,
    vcube_dimensions,
)


@dataclass
class OpMetrics:
    req_id: str
    status: str
    commit_latency_ms: float
    dissemination_latency_ms: Optional[float] = None
    overbooked: bool = False


class CentralBrokerNode:
    """C3 baseline: centralized message broker relay (Kafka/RabbitMQ single fan-out point)."""

    def __init__(self, subscriber_ids: List[str], net: NetworkFaultController) -> None:
        self.node_id = "central-broker"
        self.subscriber_ids = subscriber_ids
        self.net = net
        self.endpoint = TCPNodeEndpoint(self.node_id, "broker", net, self._on_message)

    async def start(self) -> None:
        await self.endpoint.start()

    async def stop(self) -> None:
        await self.endpoint.stop()

    async def _on_message(self, msg: Dict[str, Any]) -> None:
        if msg.get("type") == "BROKER_PUBLISH":
            fwd = {
                "type": "UNICAST_COMMIT_EVENT",
                "req_id": msg["req_id"],
                "vehicle_id": msg["vehicle_id"],
                "seats": msg["seats"],
                "remaining": msg["remaining"],
                "term": msg["term"],
                "log_index": msg["log_index"],
                "state_version": msg["state_version"],
            }
            # O(N) sequential/pooled fan-out through broker NIC
            await asyncio.gather(
                *(self.endpoint.send(sid, fwd, pad_payload=True) for sid in self.subscriber_ids)
            )


class VCubeABNode:
    """C4 baseline: Unified Leaderless Hierarchical Atomic Broadcast over VCube (Ruchel et al., LADC 2022).

    Every node maintains a Lamport logical clock and participates in total-order atomic broadcast
    across all N nodes over dynamic VCube spanning trees:
      Phase 1 (Downward tree broadcast): Origin broadcasts PROPOSAL(req_id, lamport_ts, origin)
              along the VCube spanning tree rooted at origin (O(log N) hops).
      Phase 2 (Upward hierarchical timestamp/ACK convergence): Leaves and internal nodes collect
              subcube timestamps/ACKs up the tree back to origin (O(log N) hops), certifying that
              no smaller timestamped proposal is in flight from any correct node.
      Phase 3 (Commit/Delivery broadcast): Once globally stable across all correct nodes, the
              proposal is delivered in deterministic total order (lamport_ts, origin, req_id)
              and applied identically to the reservation state machine on all N nodes.

    This faithfully captures the architectural trade-off of a single unified total-order mechanism
    over VCube: it avoids a single sequencer, achieves 0% overbooking, and keeps per-node message
    fan-out at O(log N), BUT write commit latency scales with O(log N) across ALL N participants
    (including remote WAN subscribers) rather than staying bounded by a small k-node control plane.
    """

    def __init__(
        self,
        index: int,
        all_node_ids: List[str],
        net: NetworkFaultController,
        initial_capacities: Dict[str, int],
        on_delivered: Optional[Any] = None,
    ) -> None:
        self.index = index
        self.node_id = all_node_ids[index]
        self.all_node_ids = all_node_ids
        self.n = len(all_node_ids)
        self.d = vcube_dimensions(self.n)
        self.net = net
        self.on_delivered = on_delivered

        self.lamport_clock: int = 0
        self.capacities: Dict[str, int] = dict(initial_capacities)
        self.allocated: Dict[str, int] = {v: 0 for v in initial_capacities}
        self.idempotency: Dict[str, ReservationResult] = {}

        # Active proposals awaiting subtree ACK convergence + Skeen hold-back queue for strict total order
        # req_id -> {"parent": Optional[str], "expected_children": Set[str], "acked": Set[str],
        #            "max_ts": int, "msg": dict}
        self._pending_acks: Dict[str, Dict[str, Any]] = {}
        # req_id -> {"ts": int, "origin": int, "decided": bool, "msg": dict, "future": Optional[Future]}
        self._holdback: Dict[str, Dict[str, Any]] = {}
        self._delivered_reqs: Set[str] = set()
        self._delivery_seq: int = 0

        self.endpoint = TCPNodeEndpoint(self.node_id, "data", net, self._on_message)

    async def start(self) -> None:
        await self.endpoint.start()

    async def stop(self) -> None:
        for state in self._holdback.values():
            fut = state.get("future")
            if fut and not fut.done():
                fut.cancel()
        await self.endpoint.stop()

    def _correct_indices(self) -> Set[int]:
        return {
            idx for idx, nid in enumerate(self.all_node_ids)
            if not self.net.is_crashed(nid) and self.net.can_communicate(self.node_id, nid)
        }

    async def propose(self, req_id: str, vehicle_id: str, seats: int, timeout_sec: float = 3.0) -> ReservationResult:
        if self.net.is_crashed(self.node_id):
            return ReservationResult("NO_QUORUM", req_id, vehicle_id, seats)
        if req_id in self.idempotency:
            return self.idempotency[req_id]

        self.lamport_clock += 1
        ts = self.lamport_clock
        correct = self._correct_indices()
        children = compute_spanning_tree_children(self.index, self.d, self.n, correct)
        child_ids = {self.all_node_ids[c] for c, _ in children}

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[ReservationResult] = loop.create_future()

        prop_msg = {
            "type": "AB_PROPOSE",
            "req_id": req_id,
            "vehicle_id": vehicle_id,
            "seats": seats,
            "origin": self.index,
            "ts": ts,
        }
        # Insert undecided entry into hold-back queue for strict total-order delivery
        self._holdback[req_id] = {
            "ts": ts,
            "origin": self.index,
            "decided": False,
            "msg": prop_msg,
            "future": fut,
        }
        self._pending_acks[req_id] = {
            "parent": None,
            "expected_children": child_ids,
            "acked": set(),
            "max_ts": ts,
            "msg": prop_msg,
        }

        if not children:
            await self._finalize_at_origin(req_id)
        else:
            await asyncio.gather(
                *(
                    self.endpoint.send(
                        self.all_node_ids[c_idx],
                        {**prop_msg, "max_dim": c_dim},
                        pad_payload=True,
                    )
                    for c_idx, c_dim in children
                )
            )

        try:
            return await asyncio.wait_for(fut, timeout=timeout_sec)
        except asyncio.TimeoutError:
            self._pending_acks.pop(req_id, None)
            self._holdback.pop(req_id, None)
            return ReservationResult("NO_QUORUM", req_id, vehicle_id, seats)

    async def _on_message(self, msg: Dict[str, Any]) -> None:
        mtype = msg.get("type")
        if mtype == "AB_PROPOSE":
            await self._handle_propose(msg)
        elif mtype == "AB_ACK":
            await self._handle_ack(msg)
        elif mtype == "AB_DELIVER":
            await self._handle_deliver(msg)

    async def _handle_propose(self, msg: Dict[str, Any]) -> None:
        req_id = msg["req_id"]
        ts = int(msg["ts"])
        self.lamport_clock = max(self.lamport_clock, ts) + 1
        proposed_ts = self.lamport_clock
        max_dim = int(msg.get("max_dim", 0))
        parent = msg["src"]

        if req_id not in self._delivered_reqs and req_id not in self._holdback:
            self._holdback[req_id] = {
                "ts": proposed_ts,
                "origin": int(msg["origin"]),
                "decided": False,
                "msg": msg,
                "future": None,
            }

        correct = self._correct_indices()
        children = compute_spanning_tree_children(self.index, max_dim, self.n, correct) if max_dim > 0 else []
        child_ids = {self.all_node_ids[c] for c, _ in children}

        if not children:
            await self.endpoint.send(
                parent,
                {"type": "AB_ACK", "req_id": req_id, "max_ts": proposed_ts},
            )
            return

        self._pending_acks[req_id] = {
            "parent": parent,
            "expected_children": child_ids,
            "acked": set(),
            "max_ts": proposed_ts,
            "msg": msg,
        }
        await asyncio.gather(
            *(
                self.endpoint.send(
                    self.all_node_ids[c_idx],
                    {**msg, "max_dim": c_dim},
                    pad_payload=True,
                )
                for c_idx, c_dim in children
            )
        )

    async def _handle_ack(self, msg: Dict[str, Any]) -> None:
        req_id = msg["req_id"]
        st = self._pending_acks.get(req_id)
        if st is None:
            return
        st["acked"].add(msg["src"])
        st["max_ts"] = max(st["max_ts"], int(msg["max_ts"]))
        if st["acked"] >= st["expected_children"]:
            parent = st["parent"]
            if parent is None:
                await self._finalize_at_origin(req_id)
            else:
                self._pending_acks.pop(req_id, None)
                await self.endpoint.send(
                    parent,
                    {"type": "AB_ACK", "req_id": req_id, "max_ts": st["max_ts"]},
                )

    async def _finalize_at_origin(self, req_id: str) -> None:
        st = self._pending_acks.pop(req_id, None)
        if st is None:
            return
        prop = st["msg"]
        final_ts = st["max_ts"]
        self.lamport_clock = max(self.lamport_clock, final_ts)

        # Mark decided in origin's hold-back queue and drain ready entries in deterministic total order
        hb = self._holdback.get(req_id)
        if hb is not None:
            hb["ts"] = final_ts
            hb["decided"] = True
        self._drain_holdback()

        # Broadcast final atomic decision down the VCube spanning tree
        correct = self._correct_indices()
        children = compute_spanning_tree_children(self.index, self.d, self.n, correct)
        if children:
            await asyncio.gather(
                *(
                    self.endpoint.send(
                        self.all_node_ids[c_idx],
                        {
                            "type": "AB_DELIVER",
                            "req_id": prop["req_id"],
                            "vehicle_id": prop["vehicle_id"],
                            "seats": prop["seats"],
                            "origin": prop["origin"],
                            "final_ts": final_ts,
                            "max_dim": c_dim,
                        },
                        pad_payload=True,
                    )
                    for c_idx, c_dim in children
                )
            )

    async def _handle_deliver(self, msg: Dict[str, Any]) -> None:
        req_id = msg["req_id"]
        if req_id in self._delivered_reqs:
            return
        final_ts = int(msg["final_ts"])
        self.lamport_clock = max(self.lamport_clock, final_ts)

        max_dim = int(msg.get("max_dim", 0))
        if max_dim > 0:
            correct = self._correct_indices()
            children = compute_spanning_tree_children(self.index, max_dim, self.n, correct)
            if children:
                await asyncio.gather(
                    *(
                        self.endpoint.send(
                            self.all_node_ids[c_idx],
                            {**msg, "max_dim": c_dim},
                            pad_payload=True,
                        )
                        for c_idx, c_dim in children
                    )
                )

        if req_id in self._holdback:
            self._holdback[req_id]["ts"] = final_ts
            self._holdback[req_id]["decided"] = True
        else:
            self._holdback[req_id] = {
                "ts": final_ts,
                "origin": int(msg["origin"]),
                "decided": True,
                "msg": msg,
                "future": None,
            }
        self._drain_holdback()

    def _drain_holdback(self) -> None:
        """Deliver entries strictly in deterministic (final_ts, origin, req_id) total order."""
        while self._holdback:
            min_rid = min(
                self._holdback.keys(),
                key=lambda rid: (self._holdback[rid]["ts"], self._holdback[rid]["origin"], rid),
            )
            entry = self._holdback[min_rid]
            if not entry["decided"]:
                break
            self._holdback.pop(min_rid)
            res = self._apply_atomic_delivery(entry["msg"], entry["ts"])
            fut = entry.get("future")
            if fut is not None and not fut.done():
                fut.set_result(res)

    def _apply_atomic_delivery(self, msg: Dict[str, Any], final_ts: int) -> ReservationResult:
        req_id = msg["req_id"]
        if req_id in self._delivered_reqs:
            return self.idempotency[req_id]
        self._delivered_reqs.add(req_id)
        self._delivery_seq += 1
        vid = msg["vehicle_id"]
        seats = int(msg["seats"])
        cap = self.capacities[vid]
        alloc = self.allocated[vid]
        if alloc + seats <= cap:
            self.allocated[vid] = alloc + seats
            res = ReservationResult(
                status="COMMITTED",
                req_id=req_id,
                vehicle_id=vid,
                seats=seats,
                remaining=cap - self.allocated[vid],
                term=final_ts,
                log_index=self._delivery_seq,
            )
        else:
            res = ReservationResult(
                status="REJECTED_CAPACITY",
                req_id=req_id,
                vehicle_id=vid,
                seats=seats,
                remaining=cap - alloc,
                term=final_ts,
                log_index=self._delivery_seq,
            )
        self.idempotency[req_id] = res
        if self.on_delivered is not None:
            self.on_delivered(self.node_id, req_id, time.perf_counter())
        return res


class ReservationSystemHarness:
    """Unified harness that instantiates any of C1, C2, C3, C4, or C5 on the same TCP fabric."""

    def __init__(
        self,
        mode: str,
        k_control: int,
        n_subscribers: int,
        initial_capacities: Dict[str, int],
        net_config: NetworkConfig,
        wal_dir: Optional[str] = None,
    ) -> None:
        assert mode in ("C1", "C2", "C3", "C4", "C5"), f"Unknown mode: {mode}"
        self.mode = mode
        self.k_control = k_control
        self.n_subscribers = n_subscribers
        self.initial_capacities = dict(initial_capacities)
        self.net = NetworkFaultController(net_config)

        # Dissemination tracking: req_id -> {"submit_t": float, "commit_t": float, "deliveries": Dict[node_id, float]}
        self.dissem_tracker: Dict[str, Dict[str, Any]] = {}
        self._delivery_events: Dict[str, asyncio.Event] = {}
        self._expected_deliveries: Dict[str, int] = {}

        self.raft: Optional[RaftCluster] = None
        self.broker: Optional[CentralBrokerNode] = None
        self.subscribers: List[VCubeSubscriberNode] = []
        self.ab_nodes: List[VCubeABNode] = []
        self._sub_ids = [f"sub-{i}" for i in range(n_subscribers)]
        self._rr_counter = 0
        self._suspected_roots: Set[int] = set()
        self._ab_serialize_lock = asyncio.Lock()

        if mode in ("C2", "C3", "C5"):
            self.raft = RaftCluster(
                k=k_control,
                net=self.net,
                initial_capacities=initial_capacities,
                on_commit=self._on_raft_commit,
                wal_dir=wal_dir,
                seed=net_config.seed,
            )
        if mode == "C3":
            self.broker = CentralBrokerNode(self._sub_ids, self.net)
        if mode in ("C1", "C2", "C3", "C5"):
            use_vcube_fd = mode in ("C1", "C5")
            cp_targets = self.raft.node_ids if (mode == "C5" and self.raft is not None) else None
            self.subscribers = [
                VCubeSubscriberNode(
                    index=i,
                    all_node_ids=self._sub_ids,
                    net=self.net,
                    initial_capacities=initial_capacities,
                    on_delivered=self._record_delivery,
                    enable_heartbeat_fd=use_vcube_fd,
                    control_plane_sync_targets=cp_targets,
                )
                for i in range(n_subscribers)
            ]
        if mode == "C4":
            self.ab_nodes = [
                VCubeABNode(
                    index=i,
                    all_node_ids=self._sub_ids,
                    net=self.net,
                    initial_capacities=initial_capacities,
                    on_delivered=self._record_delivery,
                )
                for i in range(n_subscribers)
            ]

    def _record_delivery(self, node_id: str, req_id: str, ts: float) -> None:
        rec = self.dissem_tracker.get(req_id)
        if rec is None:
            return
        if node_id not in rec["deliveries"]:
            rec["deliveries"][node_id] = ts
            target = self._expected_deliveries.get(req_id, self.n_subscribers)
            if len(rec["deliveries"]) >= target:
                ev = self._delivery_events.get(req_id)
                if ev is not None:
                    ev.set()

    async def _on_raft_commit(self, leader: RaftNode, entry: LogEntry, res: ReservationResult) -> None:
        """Hand off committed state transition from Raft Control Plane to Data Plane."""
        req_id = res.req_id
        rec = self.dissem_tracker.get(req_id)
        if rec is not None:
            rec["commit_t"] = time.perf_counter()

        event_payload = {
            "req_id": res.req_id,
            "vehicle_id": res.vehicle_id,
            "seats": res.seats,
            "remaining": res.remaining,
            "term": res.term,
            "log_index": res.log_index,
            "state_version": res.state_version,
        }

        if self.mode == "C2":
            # Leader unicast O(N) fan-out directly to every subscriber
            msg = {"type": "UNICAST_COMMIT_EVENT", **event_payload}
            async def _unicast_fanout() -> None:
                await asyncio.gather(
                    *(leader.endpoint.send(sid, msg, pad_payload=True) for sid in self._sub_ids)
                )
            asyncio.create_task(_unicast_fanout())
        elif self.mode == "C3":
            # Leader publishes once to central broker, which fans out O(N)
            msg = {"type": "BROKER_PUBLISH", **event_payload}
            asyncio.create_task(leader.endpoint.send("central-broker", msg, pad_payload=True))
        elif self.mode == "C5":
            # Non-oracle VCube-PS-Fed handoff: send to active non-suspected root with ACK timeout.
            # If the root fails to ACK (e.g., crashed mid-flight), fail over to next non-suspected root.
            d = vcube_dimensions(self.n_subscribers)

            async def _handoff_with_failover() -> None:
                for attempt in range(self.n_subscribers):
                    root_idx = next(
                        (i for i in range(self.n_subscribers) if i not in self._suspected_roots),
                        None,
                    )
                    if root_idx is None:
                        self._suspected_roots.clear()
                        root_idx = 0
                    loop = asyncio.get_running_loop()
                    ack_fut: asyncio.Future[int] = loop.create_future()
                    leader._root_ack_futures[res.req_id] = ack_fut
                    msg = {
                        "type": "VCUBE_COMMIT_EVENT",
                        "max_dim": d,
                        "ack_to": leader.node_id,
                        **event_payload,
                    }
                    await leader.endpoint.send(self._sub_ids[root_idx], msg, pad_payload=True)
                    try:
                        await asyncio.wait_for(ack_fut, timeout=0.14)
                        return
                    except asyncio.TimeoutError:
                        leader._root_ack_futures.pop(res.req_id, None)
                        self._suspected_roots.add(root_idx)
                    except asyncio.CancelledError:
                        leader._root_ack_futures.pop(res.req_id, None)
                        return

            asyncio.create_task(_handoff_with_failover())

    async def start(self) -> None:
        tasks = []
        if self.raft is not None:
            tasks.append(self.raft.start())
        if self.broker is not None:
            tasks.append(self.broker.start())
        for s in self.subscribers:
            tasks.append(s.start())
        for a in self.ab_nodes:
            tasks.append(a.start())
        await asyncio.gather(*tasks)
        if self.raft is not None:
            ldr = await self.raft.wait_for_leader(timeout_sec=3.0)
            if ldr is None:
                raise RuntimeError("Raft cluster failed to elect initial leader")
            # Allow one heartbeat cycle to stabilize
            await asyncio.sleep(0.06)

    async def stop(self) -> None:
        tasks = []
        if self.raft is not None:
            tasks.append(self.raft.stop())
        if self.broker is not None:
            tasks.append(self.broker.stop())
        for s in self.subscribers:
            tasks.append(s.stop())
        for a in self.ab_nodes:
            tasks.append(a.stop())
        await asyncio.gather(*tasks)

    def _alive_subscriber_count(self) -> int:
        return sum(1 for sid in self._sub_ids if not self.net.is_crashed(sid))

    async def execute_reservation(
        self,
        req_id: str,
        vehicle_id: str,
        seats: int = 1,
        wait_dissemination: bool = True,
        dissem_timeout_sec: float = 2.0,
        control_timeout_sec: float = 0.8,
        target_subset: Optional[List[str]] = None,
    ) -> OpMetrics:
        t0 = time.perf_counter()
        expected = self._alive_subscriber_count()
        self.dissem_tracker[req_id] = {"submit_t": t0, "commit_t": None, "deliveries": {}}
        self._expected_deliveries[req_id] = expected
        ev = asyncio.Event()
        self._delivery_events[req_id] = ev

        if self.mode == "C1":
            # Round-robin across alive subscribers (decentralized multi-agency entry)
            alive = [s for s in self.subscribers if not self.net.is_crashed(s.node_id)]
            if not alive:
                return OpMetrics(req_id, "NO_QUORUM", (time.perf_counter() - t0) * 1000.0)
            sub = alive[self._rr_counter % len(alive)]
            self._rr_counter += 1
            ok, _ = await sub.originate_causal_reservation(req_id, vehicle_id, seats)
            commit_ms = (time.perf_counter() - t0) * 1000.0
            status = "COMMITTED" if ok else "REJECTED_CAPACITY"
        elif self.mode == "C4":
            alive = [a for a in self.ab_nodes if not self.net.is_crashed(a.node_id)]
            if not alive:
                return OpMetrics(req_id, "NO_QUORUM", (time.perf_counter() - t0) * 1000.0)
            node = alive[self._rr_counter % len(alive)]
            self._rr_counter += 1
            # Deterministic atomic order across concurrent proposals
            res = await node.propose(req_id, vehicle_id, seats, timeout_sec=control_timeout_sec * 2.5)
            commit_ms = (time.perf_counter() - t0) * 1000.0
            status = res.status
        else:
            assert self.raft is not None
            res = await self.raft.submit(
                req_id, vehicle_id, seats, timeout_sec=control_timeout_sec, target_subset=target_subset
            )
            commit_ms = (time.perf_counter() - t0) * 1000.0
            status = res.status

        dissem_ms: Optional[float] = None
        if status == "COMMITTED" and wait_dissemination and expected > 0:
            try:
                await asyncio.wait_for(ev.wait(), timeout=dissem_timeout_sec)
                deliveries = self.dissem_tracker[req_id]["deliveries"]
                if deliveries:
                    dissem_ms = (max(deliveries.values()) - t0) * 1000.0
            except asyncio.TimeoutError:
                deliveries = self.dissem_tracker[req_id]["deliveries"]
                if deliveries:
                    dissem_ms = (max(deliveries.values()) - t0) * 1000.0

        return OpMetrics(req_id=req_id, status=status, commit_latency_ms=commit_ms, dissemination_latency_ms=dissem_ms)

    def check_overbooking_summary(self) -> Dict[str, Any]:
        """Compute exact overbooking count across all vehicles."""
        if self.mode == "C1":
            # In C1, count total uniquely accepted seats per vehicle across all subscribers
            accepted_per_vehicle: Dict[str, Set[str]] = {v: set() for v in self.initial_capacities}
            # Each subscriber's causal_allocated reflects all accepted events it saw; take max across subscribers
            max_alloc: Dict[str, int] = {v: 0 for v in self.initial_capacities}
            for s in self.subscribers:
                for v, cnt in s.causal_allocated.items():
                    max_alloc[v] = max(max_alloc[v], cnt)
            total_committed = sum(max_alloc.values())
            overbooked_seats = sum(max(0, max_alloc[v] - self.initial_capacities[v]) for v in self.initial_capacities)
            return {
                "total_committed_seats": total_committed,
                "overbooked_seats": overbooked_seats,
                "overbooking_rate_pct": (100.0 * overbooked_seats / max(1, total_committed)),
                "per_vehicle_alloc": max_alloc,
            }
        elif self.mode == "C4":
            # Check consistency across all alive AB nodes
            max_alloc = {v: 0 for v in self.initial_capacities}
            for a in self.ab_nodes:
                if not self.net.is_crashed(a.node_id):
                    for v, cnt in a.allocated.items():
                        max_alloc[v] = max(max_alloc[v], cnt)
            total_committed = sum(max_alloc.values())
            overbooked_seats = sum(max(0, max_alloc[v] - self.initial_capacities[v]) for v in self.initial_capacities)
            return {
                "total_committed_seats": total_committed,
                "overbooked_seats": overbooked_seats,
                "overbooking_rate_pct": (100.0 * overbooked_seats / max(1, total_committed)),
                "per_vehicle_alloc": max_alloc,
            }
        else:
            assert self.raft is not None
            # Check committed state across ALL Raft nodes (even partitioned ones!)
            max_alloc = {v: 0 for v in self.initial_capacities}
            for node in self.raft.nodes.values():
                for v, cnt in node.allocated.items():
                    max_alloc[v] = max(max_alloc[v], cnt)
            total_committed = sum(max_alloc.values())
            overbooked_seats = sum(max(0, max_alloc[v] - self.initial_capacities[v]) for v in self.initial_capacities)
            return {
                "total_committed_seats": total_committed,
                "overbooked_seats": overbooked_seats,
                "overbooking_rate_pct": (100.0 * overbooked_seats / max(1, total_committed)),
                "per_vehicle_alloc": max_alloc,
            }
