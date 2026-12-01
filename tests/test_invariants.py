"""Comprehensive unit and integration tests for VCube-PS-Fed safety, liveness, idempotence, and topology."""

import asyncio
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from vcube_ps_fed.baselines import ReservationSystemHarness
from vcube_ps_fed.network import NetworkConfig
from vcube_ps_fed.vcube import cluster_c, compute_spanning_tree_children, vcube_dimensions


class TestVCubeTopology(unittest.TestCase):
    def test_spanning_tree_exact_coverage_and_fault_reconfiguration(self):
        for n in (4, 5, 8, 12, 16, 32, 64):
            d = vcube_dimensions(n)
            for crashed in (set(), {1}, {1, 3}, {0, 2, n - 1}):
                correct = set(range(n)) - crashed
                if not correct:
                    continue
                root = min(correct)
                visited = {root}
                queue = [(root, d, 0)]
                max_depth = 0
                edges = 0
                while queue:
                    node, max_dim, depth = queue.pop(0)
                    max_depth = max(max_depth, depth)
                    for child, c_dim in compute_spanning_tree_children(node, max_dim, n, correct):
                        self.assertNotIn(child, visited, f"Duplicate delivery to {child} for n={n}")
                        visited.add(child)
                        edges += 1
                        queue.append((child, c_dim, depth + 1))
                self.assertEqual(visited, correct, f"Missed nodes for n={n}, crashed={crashed}")
                self.assertEqual(edges, len(correct) - 1)
                self.assertLessEqual(max_depth, d)


class TestDistributedInvariants(unittest.TestCase):
    def test_safety_zero_overbooking_across_c2_c3_c4_c5_and_conflict_in_c1(self):
        async def run():
            caps = {"bus-1": 5, "bus-2": 5}
            cfg = NetworkConfig(control_delay_ms=1.5, data_delay_ms=4.0, egress_bw_mbps=50.0, payload_pad_bytes=256)

            # C1 (Causal only): concurrent requests across multiple subscribers must trigger overbooking
            h1 = ReservationSystemHarness("C1", k_control=5, n_subscribers=8, initial_capacities=caps, net_config=cfg)
            await h1.start()
            try:
                tasks = [
                    h1.execute_reservation(f"c1-r-{i}", "bus-1", 1, wait_dissemination=False)
                    for i in range(16)
                ]
                await asyncio.gather(*tasks)
                await asyncio.sleep(0.15)
                ov1 = h1.check_overbooking_summary()
                self.assertGreater(ov1["overbooked_seats"], 0, "C1 should demonstrate overbooking under contention")
            finally:
                await h1.stop()

            # C2, C3, C4, C5 must NEVER overbook even under simultaneous contention
            for mode in ("C2", "C3", "C4", "C5"):
                h = ReservationSystemHarness(mode, k_control=5, n_subscribers=8, initial_capacities=caps, net_config=cfg)
                await h.start()
                try:
                    tasks = [
                        h.execute_reservation(f"{mode}-r-{i}", "bus-1", 1, wait_dissemination=True)
                        for i in range(16)
                    ]
                    results = await asyncio.gather(*tasks)
                    committed = sum(1 for r in results if r.status == "COMMITTED")
                    rejected = sum(1 for r in results if r.status == "REJECTED_CAPACITY")
                    self.assertEqual(committed, 5, f"{mode}: expected exactly 5 committed seats, got {committed}")
                    self.assertEqual(rejected, 11, f"{mode}: expected 11 rejected requests, got {rejected}")
                    ov = h.check_overbooking_summary()
                    self.assertEqual(ov["overbooked_seats"], 0, f"{mode}: overbooking detected!")
                finally:
                    await h.stop()

        asyncio.run(run())

    def test_idempotent_retries_and_wal_persistence(self):
        async def run():
            caps = {"bus-1": 4}
            cfg = NetworkConfig(control_delay_ms=1.0, data_delay_ms=1.5, egress_bw_mbps=50.0, payload_pad_bytes=128)
            with tempfile.TemporaryDirectory() as tmpdir:
                h = ReservationSystemHarness(
                    "C5", k_control=5, n_subscribers=8, initial_capacities=caps, net_config=cfg, wal_dir=tmpdir
                )
                await h.start()
                try:
                    # Submit same req_id 5 times (simulating gateway/client retries)
                    r1 = await h.execute_reservation("dup-req-42", "bus-1", 2, wait_dissemination=True)
                    self.assertEqual(r1.status, "COMMITTED")
                    ldr = h.raft.get_leader()
                    for _ in range(4):
                        rd = await ldr.propose_reservation("dup-req-42", "bus-1", 2)
                        self.assertEqual(rd.status, "COMMITTED")
                        self.assertTrue(rd.duplicate)
                        self.assertEqual(rd.state_version, 1)
                    # Exactly 2 seats must remain (not 0 and not overbooked)
                    self.assertEqual(ldr.allocated["bus-1"], 2)
                    # Verify all 8 subscribers converged to remaining == 2
                    for sub in h.subscribers:
                        self.assertEqual(sub.remaining["bus-1"], 2)
                    saved_term = ldr.current_term
                    saved_log_len = len(ldr.log)
                    saved_leader_id = ldr.node_id
                finally:
                    await h.stop()

                # Verify genuine SQLite WAL crash-recovery reload on restart
                from vcube_ps_fed.network import NetworkFaultController
                from vcube_ps_fed.raft import RaftNode

                net2 = NetworkFaultController(cfg)
                restarted = RaftNode(
                    node_id=saved_leader_id,
                    peers=h.raft.node_ids,
                    net=net2,
                    initial_capacities=caps,
                    wal_path=os.path.join(tmpdir, f"{saved_leader_id}.db"),
                )
                try:
                    self.assertEqual(restarted.current_term, saved_term)
                    self.assertEqual(len(restarted.log), saved_log_len)
                    self.assertEqual(restarted.log[0].command["req_id"], "dup-req-42")
                finally:
                    if restarted._wal_conn is not None:
                        restarted._wal_conn.close()

        asyncio.run(run())

    def test_leader_failover_and_network_partition_safety(self):
        async def run():
            caps = {"bus-1": 20}
            cfg = NetworkConfig(control_delay_ms=1.5, data_delay_ms=2.0, egress_bw_mbps=50.0, payload_pad_bytes=128)
            h = ReservationSystemHarness("C5", k_control=5, n_subscribers=8, initial_capacities=caps, net_config=cfg)
            await h.start()
            try:
                # 1. Commit 3 writes normally
                for i in range(3):
                    r = await h.execute_reservation(f"pre-{i}", "bus-1", 1, wait_dissemination=True)
                    self.assertEqual(r.status, "COMMITTED")

                # 2. Crash current Raft leader -> cluster must elect a new leader and keep committing
                old_leader = h.raft.get_leader().node_id
                h.net.crash(old_leader)
                new_ldr = await h.raft.wait_for_leader(timeout_sec=2.0)
                self.assertIsNotNone(new_ldr)
                self.assertNotEqual(new_ldr.node_id, old_leader)
                r_after = await h.execute_reservation("post-failover", "bus-1", 2, wait_dissemination=True)
                self.assertEqual(r_after.status, "COMMITTED")

                # Recover old leader and test 3 | 2 partition
                h.net.recover(old_leader)
                await asyncio.sleep(0.15)
                maj = {"raft-0", "raft-1", "raft-2"}
                mino = {"raft-3", "raft-4"}
                all_subs = {s.node_id for s in h.subscribers}
                h.net.set_partition([maj | all_subs, mino])
                await asyncio.sleep(0.45)  # Allow minority leader (if any) to step down and majority to elect

                r_maj = await h.execute_reservation(
                    "part-maj", "bus-1", 2, wait_dissemination=True, target_subset=list(maj)
                )
                self.assertEqual(r_maj.status, "COMMITTED")

                r_min = await h.execute_reservation(
                    "part-min", "bus-1", 2, wait_dissemination=False, control_timeout_sec=0.35, target_subset=list(mino)
                )
                self.assertEqual(r_min.status, "NO_QUORUM")

                # Minority nodes still serve local committed reads flagged stale_possible=True
                min_read = h.raft.nodes["raft-3"].read_committed_local("bus-1")
                self.assertTrue(min_read["stale_possible"])
                self.assertLessEqual(min_read["allocated"], 20)

                ov = h.check_overbooking_summary()
                self.assertEqual(ov["overbooked_seats"], 0)
            finally:
                await h.stop()

        asyncio.run(run())

    def test_subscriber_crash_reconfiguration_in_vcube_ps_fed(self):
        async def run():
            caps = {"bus-1": 40}
            cfg = NetworkConfig(control_delay_ms=1.0, data_delay_ms=1.5, egress_bw_mbps=50.0, payload_pad_bytes=128)
            h = ReservationSystemHarness("C5", k_control=5, n_subscribers=16, initial_capacities=caps, net_config=cfg)
            await h.start()
            try:
                # Commit 3 baseline events before crashes
                for i in range(3):
                    r = await h.execute_reservation(f"pre-sub-{i}", "bus-1", 1, wait_dissemination=True)
                    self.assertEqual(r.status, "COMMITTED")

                # Crash 4 subscribers mid-flight (including root sub-0 and internal routers sub-1, sub-2, sub-8)
                # WITHOUT any oracle: VCube heartbeat FD + root ACK failover + state_version sync must recover 100%!
                for sid in ("sub-0", "sub-1", "sub-2", "sub-8"):
                    h.net.crash(sid)

                for i in range(5):
                    r = await h.execute_reservation(
                        f"sub-crash-{i}", "bus-1", 1, wait_dissemination=True, dissem_timeout_sec=1.5
                    )
                    self.assertEqual(r.status, "COMMITTED")

                # Allow round-robin VCube heartbeat/sync cycle to drain any in-flight version gaps
                await asyncio.sleep(0.60)
                alive_subs = [s for s in h.subscribers if not h.net.is_crashed(s.node_id)]
                self.assertEqual(len(alive_subs), 12)
                for s in alive_subs:
                    self.assertEqual(s.applied_version, 8, f"{s.node_id} applied_version={s.applied_version} != 8")
                    self.assertEqual(s.remaining["bus-1"], 32, f"{s.node_id} remaining={s.remaining['bus-1']} != 32")
            finally:
                await h.stop()

        asyncio.run(run())

    def test_control_plane_sync_fallback_when_all_peers_lack_version(self):
        async def run():
            caps = {"bus-1": 20}
            cfg = NetworkConfig(control_delay_ms=1.0, data_delay_ms=1.5, egress_bw_mbps=50.0, payload_pad_bytes=128)
            h = ReservationSystemHarness("C5", k_control=5, n_subscribers=4, initial_capacities=caps, net_config=cfg)
            await h.start()
            try:
                for i in range(3):
                    r = await h.execute_reservation(f"fb-{i}", "bus-1", 1, wait_dissemination=True)
                    self.assertEqual(r.status, "COMMITTED")

                # Simulate an extreme scenario where every subscriber lost version 2 from its local history
                # and sub-3 missed version 2 while holding version 3 buffered behind the gap
                for s in h.subscribers:
                    s.event_history.pop(2, None)
                sub3 = h.subscribers[3]
                sub3.applied_version = 1
                sub3.remaining["bus-1"] = 19
                sub3.pending_by_version = {3: dict(h.raft.get_leader().committed_events_by_version[3])}

                # Allow heartbeat/gap-sync loop to escalate from peers to the Raft control plane
                await asyncio.sleep(0.45)
                self.assertEqual(sub3.applied_version, 3)
                self.assertEqual(sub3.remaining["bus-1"], 17)
            finally:
                await h.stop()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main(verbosity=2)
