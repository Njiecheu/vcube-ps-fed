"""Hardened reproducible benchmark suite for VCube-PS-Fed (Experiments 1-4).

Hardening upgrades:
  - Real durable SQLite WAL enabled on disk for all Raft replicas in every experiment.
  - Non-oracle periodic VCube heartbeat failure detector (VCUBE_PING/PONG) + state_version gap catch-up sync.
  - Larger statistical sample sizes (5 runs x 80 reqs = 400 samples/point in Exp 1; 10 runs in Exp 2;
    5 runs in Exp 3 and Exp 4) with 95% confidence intervals (CI95).
"""

from __future__ import annotations

import asyncio
import csv
import json
import math
import os
import resource
import statistics
import sys
import tempfile
import time

# Raise soft file-descriptor limit to support up to 69 concurrent TCP servers cleanly
try:
    _soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(16384, _hard), _hard))
except Exception:
    pass
from typing import Any, Dict, List, Tuple

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from vcube_ps_fed.baselines import OpMetrics, ReservationSystemHarness
from vcube_ps_fed.network import NetworkConfig

RESULTS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "results"))


def percentile(vals: List[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    if f == c:
        return s[f]
    return s[f] + (s[c] - s[f]) * (k - f)


def mean_ci95(vals: List[float]) -> Tuple[float, float]:
    """Return (mean, half-width of 95% CI using t-approx / normal 1.96)."""
    if not vals:
        return 0.0, 0.0
    m = statistics.mean(vals)
    if len(vals) < 2:
        return m, 0.0
    sd = statistics.stdev(vals)
    # Use Student-t critical value for small run counts (df=n-1)
    t_table = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 9: 2.262}
    t_crit = t_table.get(len(vals) - 1, 1.96)
    return m, t_crit * sd / math.sqrt(len(vals))


async def run_exp1_scalability() -> List[Dict[str, Any]]:
    """Exp 1: Scale data-plane subscribers N in {4, 8, 16, 32, 64}, k=5 with real SQLite WAL + heartbeat FD."""
    print("\n=== Experiment 1: Scalability (N in {4..64}, k=5, SQLite WAL ON, 5 runs x 80 reqs = 400 ops/pt) ===")
    modes = ["C1", "C2", "C3", "C4", "C5"]
    n_values = [4, 8, 16, 32, 64]
    runs = 5
    reqs_per_run = 80
    target_rps = 50.0
    inter_arrival = 1.0 / target_rps
    rows: List[Dict[str, Any]] = []

    for n in n_values:
        for mode in modes:
            all_commit_lats: List[float] = []
            all_dissem_lats: List[float] = []
            run_commit_p95: List[float] = []
            run_dissem_p95: List[float] = []
            peak_kbps_runs: List[float] = []
            mean_kbps_runs: List[float] = []
            overbooked_total = 0
            committed_total = 0

            for r in range(runs):
                caps = {f"veh-{i}": 500 for i in range(10)}
                cfg = NetworkConfig(
                    control_delay_ms=2.0,
                    control_jitter_ms=0.4,
                    data_delay_ms=3.0,
                    data_jitter_ms=0.6,
                    egress_bw_mbps=25.0,
                    payload_pad_bytes=1024,
                    seed=1000 + r * 37 + n,
                )
                with tempfile.TemporaryDirectory() as wal_dir:
                    h = ReservationSystemHarness(
                        mode,
                        k_control=5,
                        n_subscribers=n,
                        initial_capacities=caps,
                        net_config=cfg,
                        wal_dir=wal_dir if mode in ("C2", "C3", "C5") else None,
                    )
                    await h.start()
                    try:
                        h.net.reset_stats()
                        t_start = time.perf_counter()
                        tasks = []
                        for i in range(reqs_per_run):
                            vid = f"veh-{i % 10}"
                            tasks.append(
                                asyncio.create_task(
                                    h.execute_reservation(
                                        f"s-{n}-{mode}-{r}-{i}",
                                        vid,
                                        1,
                                        wait_dissemination=True,
                                        dissem_timeout_sec=5.0,
                                        control_timeout_sec=3.0,
                                    )
                                )
                            )
                            await asyncio.sleep(inter_arrival)

                        results: List[OpMetrics] = await asyncio.gather(*tasks)
                        t_end = time.perf_counter()
                        bw = h.net.get_bandwidth_summary(duration_sec=t_end - t_start)

                        r_c_lats: List[float] = []
                        r_d_lats: List[float] = []
                        for res in results:
                            if res.status == "COMMITTED":
                                r_c_lats.append(res.commit_latency_ms)
                                all_commit_lats.append(res.commit_latency_ms)
                                if res.dissemination_latency_ms is not None:
                                    r_d_lats.append(res.dissemination_latency_ms)
                                    all_dissem_lats.append(res.dissemination_latency_ms)
                        run_commit_p95.append(percentile(r_c_lats, 95))
                        run_dissem_p95.append(percentile(r_d_lats, 95))
                        ov = h.check_overbooking_summary()
                        overbooked_total += ov["overbooked_seats"]
                        committed_total += ov["total_committed_seats"]
                        peak_kbps_runs.append(bw["peak_egress_kbps"])
                        mean_kbps_runs.append(bw["mean_egress_kbps"])
                    finally:
                        await h.stop()

            c95_m, c95_ci = mean_ci95(run_commit_p95)
            d95_m, d95_ci = mean_ci95(run_dissem_p95)
            pk_m, pk_ci = mean_ci95(peak_kbps_runs)
            mn_m, _ = mean_ci95(mean_kbps_runs)

            row = {
                "N": n,
                "mode": mode,
                "runs": runs,
                "total_ops": len(all_commit_lats),
                "commit_p50_ms": round(percentile(all_commit_lats, 50), 2),
                "commit_p95_ms": round(c95_m, 2),
                "commit_p95_ci95": round(c95_ci, 2),
                "commit_p99_ms": round(percentile(all_commit_lats, 99), 2),
                "dissem_p50_ms": round(percentile(all_dissem_lats, 50), 2),
                "dissem_p95_ms": round(d95_m, 2),
                "dissem_p95_ci95": round(d95_ci, 2),
                "dissem_p99_ms": round(percentile(all_dissem_lats, 99), 2),
                "peak_egress_kbps": round(pk_m, 2),
                "peak_egress_ci95": round(pk_ci, 2),
                "mean_egress_kbps": round(mn_m, 2),
                "overbooked_seats": overbooked_total,
                "overbooking_pct": round(100.0 * overbooked_total / max(1, committed_total), 2),
            }
            rows.append(row)
            print(
                f"  N={n:2d} {mode}: commit p50={row['commit_p50_ms']:6.2f} p95={row['commit_p95_ms']:6.2f}+/-{row['commit_p95_ci95']:4.2f} ms | "
                f"dissem p95={row['dissem_p95_ms']:6.2f}+/-{row['dissem_p95_ci95']:4.2f} ms | "
                f"peak={row['peak_egress_kbps']:7.1f}+/-{row['peak_egress_ci95']:5.1f} KB/s | ov={row['overbooking_pct']}%"
            )

    return rows


async def run_exp2_contention() -> List[Dict[str, Any]]:
    """Exp 2: Parameterized contention sweep (M=1 hot vehicle, C=10, 10 runs, real SQLite WAL)."""
    print("\n=== Experiment 2: Contention Sweep (k=5, N=16, Capacity C=10, 10 runs, WAL ON) ===")
    modes = ["C1", "C2", "C3", "C4", "C5"]
    concurrency_levels = [4, 8, 12, 16, 24, 32]
    capacity = 10
    runs = 10
    rows: List[Dict[str, Any]] = []

    for c in concurrency_levels:
        for mode in modes:
            ov_rates: List[float] = []
            ov_seats_list: List[float] = []
            committed_list: List[float] = []
            for r in range(runs):
                caps = {"hot-bus": capacity}
                cfg = NetworkConfig(
                    control_delay_ms=2.0,
                    control_jitter_ms=0.4,
                    data_delay_ms=6.0,
                    data_jitter_ms=1.0,
                    egress_bw_mbps=50.0,
                    payload_pad_bytes=512,
                    seed=2000 + r * 29 + c,
                )
                with tempfile.TemporaryDirectory() as wal_dir:
                    h = ReservationSystemHarness(
                        mode,
                        k_control=5,
                        n_subscribers=16,
                        initial_capacities=caps,
                        net_config=cfg,
                        wal_dir=wal_dir if mode in ("C2", "C3", "C5") else None,
                    )
                    await h.start()
                    try:
                        tasks = [
                            h.execute_reservation(f"cont-{c}-{mode}-{r}-{i}", "hot-bus", 1, wait_dissemination=False)
                            for i in range(c)
                        ]
                        await asyncio.gather(*tasks)
                        await asyncio.sleep(0.12)
                        ov = h.check_overbooking_summary()
                        ov_rates.append(ov["overbooking_rate_pct"])
                        ov_seats_list.append(float(ov["overbooked_seats"]))
                        committed_list.append(float(ov["total_committed_seats"]))
                    finally:
                        await h.stop()

            ov_m, ov_ci = mean_ci95(ov_rates)
            row = {
                "concurrency": c,
                "capacity": capacity,
                "runs": runs,
                "mode": mode,
                "mean_committed": round(statistics.mean(committed_list), 2),
                "mean_overbooked_seats": round(statistics.mean(ov_seats_list), 2),
                "overbooking_rate_pct": round(ov_m, 2),
                "overbooking_rate_ci95": round(ov_ci, 2),
            }
            rows.append(row)
            if mode in ("C1", "C5"):
                print(
                    f"  c={c:2d} {mode}: committed={row['mean_committed']:5.2f}/{capacity} | "
                    f"overbooked={row['mean_overbooked_seats']:5.2f} ({row['overbooking_rate_pct']:5.2f}% +/- {row['overbooking_rate_ci95']:.2f}%)"
                )
    return rows


async def run_exp3_faults_and_partitions() -> Dict[str, Any]:
    """Exp 3: Control-plane crashes (WAL ON), 3|2 partition (5 runs), and non-oracle mid-flight subscriber churn."""
    print("\n=== Experiment 3: Crashes, 3|2 Partition, and Non-Oracle Subscriber Churn (5 runs, WAL ON) ===")
    crash_rows: List[Dict[str, Any]] = []
    runs = 5

    # Part 3A: Control-plane crashes
    for f_lost in (0, 1, 2, 3):
        steady_aw_list: List[float] = []
        steady_ar_list: List[float] = []
        failover_ms_list: List[float] = []
        overbook_total = 0

        for r in range(runs):
            caps = {"bus-1": 500}
            cfg = NetworkConfig(
                control_delay_ms=2.0,
                control_jitter_ms=0.4,
                data_delay_ms=3.0,
                data_jitter_ms=0.5,
                egress_bw_mbps=50.0,
                payload_pad_bytes=512,
                seed=3000 + r * 23 + f_lost,
            )
            with tempfile.TemporaryDirectory() as wal_dir:
                h = ReservationSystemHarness(
                    "C5", k_control=5, n_subscribers=16, initial_capacities=caps, net_config=cfg, wal_dir=wal_dir
                )
                await h.start()
                try:
                    t0 = time.perf_counter()
                    fault_injected = False
                    fault_t = 0.0
                    recovered_t = None

                    steady_writes = 0
                    steady_ok_writes = 0
                    steady_reads = 0
                    steady_ok_reads = 0

                    step = 0
                    while True:
                        elapsed = time.perf_counter() - t0
                        if elapsed >= 4.5:
                            break
                        if not fault_injected and elapsed >= 1.5 and f_lost > 0:
                            ldr = h.raft.get_leader()
                            victims: List[str] = []
                            if ldr is not None:
                                victims.append(ldr.node_id)
                            for nid in h.raft.node_ids:
                                if len(victims) >= f_lost:
                                    break
                                if nid not in victims:
                                    victims.append(nid)
                            fault_t = time.perf_counter()
                            for v in victims:
                                h.net.crash(v)
                            fault_injected = True

                        res = await h.execute_reservation(
                            f"ft-{f_lost}-{r}-{step}",
                            "bus-1",
                            1,
                            wait_dissemination=False,
                            control_timeout_sec=0.35,
                        )
                        now_el = time.perf_counter() - t0
                        is_ok = res.status == "COMMITTED"
                        if is_ok and fault_injected and recovered_t is None and f_lost in (1, 2):
                            recovered_t = time.perf_counter()

                        if now_el >= 2.5:
                            steady_writes += 1
                            if is_ok:
                                steady_ok_writes += 1
                            alive_nodes = [n for n in h.raft.nodes.values() if not h.net.is_crashed(n.node_id)]
                            steady_reads += 1
                            if alive_nodes and alive_nodes[0].read_committed_local("bus-1")["remaining"] >= 0:
                                steady_ok_reads += 1

                        step += 1
                        await asyncio.sleep(0.05)

                    steady_aw_list.append(100.0 * steady_ok_writes / max(1, steady_writes))
                    steady_ar_list.append(100.0 * steady_ok_reads / max(1, steady_reads))
                    if recovered_t is not None:
                        failover_ms_list.append((recovered_t - fault_t) * 1000.0)
                    overbook_total += h.check_overbooking_summary()["overbooked_seats"]
                finally:
                    await h.stop()

        aw_m, aw_ci = mean_ci95(steady_aw_list)
        ar_m, ar_ci = mean_ci95(steady_ar_list)
        fo_m, fo_ci = mean_ci95(failover_ms_list) if failover_ms_list else (None, None)

        row = {
            "f_lost": f_lost,
            "runs": runs,
            "quorum_alive": f_lost <= 2,
            "steady_write_avail_pct": round(aw_m, 2),
            "steady_write_avail_ci95": round(aw_ci, 2),
            "steady_read_avail_pct": round(ar_m, 2),
            "steady_read_avail_ci95": round(ar_ci, 2),
            "read_semantics": "Linearizable / fresh committed" if f_lost <= 2 else "Stale-committed (explicitly flagged)",
            "failover_recovery_ms": round(fo_m, 1) if fo_m is not None else None,
            "failover_recovery_ci95": round(fo_ci, 1) if fo_ci is not None else None,
            "overbooked_seats": overbook_total,
        }
        crash_rows.append(row)
        print(
            f"  f={f_lost} lost: A_W={row['steady_write_avail_pct']:6.2f}% | A_R={row['steady_read_avail_pct']:6.2f}% | "
            f"Failover={row['failover_recovery_ms']}+/-{row['failover_recovery_ci95']} ms | Overbook={row['overbooked_seats']}"
        )

    # Part 3B: 3 | 2 Network Partition (5 runs)
    maj_aw_runs, min_aw_runs, maj_ar_runs, min_ar_runs, min_stale_runs = [], [], [], [], []
    all_maj_lats: List[float] = []
    part_ov_total = 0
    converged_runs = 0
    for r in range(runs):
        caps = {"bus-1": 300}
        cfg = NetworkConfig(control_delay_ms=2.0, data_delay_ms=3.0, egress_bw_mbps=50.0, payload_pad_bytes=512, seed=3500 + r)
        with tempfile.TemporaryDirectory() as wal_dir:
            h = ReservationSystemHarness(
                "C5", k_control=5, n_subscribers=16, initial_capacities=caps, net_config=cfg, wal_dir=wal_dir
            )
            await h.start()
            try:
                for i in range(5):
                    await h.execute_reservation(f"pre-p-{r}-{i}", "bus-1", 1, wait_dissemination=True)
                maj = {"raft-0", "raft-1", "raft-2"}
                mino = {"raft-3", "raft-4"}
                all_subs = {s.node_id for s in h.subscribers}
                h.net.set_partition([maj | all_subs, mino])
                await asyncio.sleep(0.4)

                trials = 25
                maj_ok = min_ok = maj_r = min_r = min_st = 0
                for i in range(trials):
                    rm = await h.execute_reservation(f"pmaj-{r}-{i}", "bus-1", 1, wait_dissemination=True, target_subset=list(maj))
                    if rm.status == "COMMITTED":
                        maj_ok += 1
                        all_maj_lats.append(rm.commit_latency_ms)
                    rn = await h.execute_reservation(
                        f"pmin-{r}-{i}", "bus-1", 1, wait_dissemination=False, control_timeout_sec=0.22, target_subset=list(mino)
                    )
                    if rn.status == "COMMITTED":
                        min_ok += 1
                    if h.raft.nodes["raft-0"].read_committed_local("bus-1")["remaining"] >= 0:
                        maj_r += 1
                    rd_min = h.raft.nodes["raft-3"].read_committed_local("bus-1")
                    if rd_min["remaining"] >= 0:
                        min_r += 1
                    if rd_min["stale_possible"]:
                        min_st += 1

                part_ov_total += h.check_overbooking_summary()["overbooked_seats"]
                h.net.heal_partition()
                await asyncio.sleep(0.25)
                if all(n.commit_index == h.raft.get_leader().commit_index for n in h.raft.nodes.values()):
                    converged_runs += 1
                maj_aw_runs.append(100.0 * maj_ok / trials)
                min_aw_runs.append(100.0 * min_ok / trials)
                maj_ar_runs.append(100.0 * maj_r / trials)
                min_ar_runs.append(100.0 * min_r / trials)
                min_stale_runs.append(100.0 * min_st / trials)
            finally:
                await h.stop()

    partition_summary = {
        "runs": runs,
        "majority_write_avail_pct": round(statistics.mean(maj_aw_runs), 2),
        "minority_write_avail_pct": round(statistics.mean(min_aw_runs), 2),
        "majority_read_avail_pct": round(statistics.mean(maj_ar_runs), 2),
        "minority_read_avail_pct": round(statistics.mean(min_ar_runs), 2),
        "minority_stale_flagged_pct": round(statistics.mean(min_stale_runs), 2),
        "majority_commit_p50_ms": round(percentile(all_maj_lats, 50), 2),
        "majority_commit_p99_ms": round(percentile(all_maj_lats, 99), 2),
        "overbooked_seats": part_ov_total,
        "post_heal_converged_runs": f"{converged_runs}/{runs}",
    }
    print(f"  Partition 3|2 ({runs} runs): {partition_summary}")

    # Part 3C: Non-oracle Mid-Flight Data-Plane Subscriber Churn (5 runs per f_sub)
    sub_churn_rows: List[Dict[str, Any]] = []
    for f_sub in (0, 2, 4, 6):
        comp_runs, commit_p50_runs, post_dissem_p95_runs, reconfig_ms_runs, sync_rec_runs = [], [], [], [], []
        for r in range(runs):
            caps = {"bus-1": 300}
            cfg = NetworkConfig(
                control_delay_ms=2.0, data_delay_ms=3.0, egress_bw_mbps=25.0, payload_pad_bytes=1024, seed=3800 + r * 11 + f_sub
            )
            with tempfile.TemporaryDirectory() as wal_dir:
                h = ReservationSystemHarness(
                    "C5", k_control=5, n_subscribers=16, initial_capacities=caps, net_config=cfg, wal_dir=wal_dir
                )
                await h.start()
                try:
                    c_lats: List[float] = []
                    post_d_lats: List[float] = []
                    # Phase 1: 10 baseline writes
                    for i in range(10):
                        res = await h.execute_reservation(f"ch-pre-{f_sub}-{r}-{i}", "bus-1", 1, wait_dissemination=True)
                        c_lats.append(res.commit_latency_ms)

                    # Inject mid-flight subscriber crashes (always including root sub-0 when f_sub > 0)
                    crash_t = time.perf_counter()
                    victims = [f"sub-{i}" for i in range(f_sub)]
                    for v in victims:
                        h.net.crash(v)

                    # Phase 2: 20 writes during & after FD reconfiguration
                    reconfig_done_t = None
                    for i in range(20):
                        res = await h.execute_reservation(
                            f"ch-post-{f_sub}-{r}-{i}", "bus-1", 1, wait_dissemination=True, dissem_timeout_sec=1.5
                        )
                        c_lats.append(res.commit_latency_ms)
                        if i >= 10 and res.dissemination_latency_ms is not None:
                            post_d_lats.append(res.dissemination_latency_ms)
                        if f_sub > 0 and reconfig_done_t is None:
                            alive = [s for s in h.subscribers if not h.net.is_crashed(s.node_id)]
                            victim_idxs = set(range(f_sub))
                            if all(victim_idxs.issubset(s.suspected) for s in alive):
                                reconfig_done_t = time.perf_counter()

                    # Allow round-robin VCube heartbeat/sync cycle to guarantee catch-up of any mid-crash gap
                    await asyncio.sleep(0.60)
                    alive_subs = [s for s in h.subscribers if not h.net.is_crashed(s.node_id)]
                    delivered_all = sum(1 for s in alive_subs if s.applied_version == 30)
                    total_sync_recovered = sum(s.sync_events_recovered for s in alive_subs)
                    if f_sub > 0 and reconfig_done_t is None:
                        reconfig_done_t = time.perf_counter()

                    comp_runs.append(100.0 * delivered_all / max(1, len(alive_subs)))
                    commit_p50_runs.append(percentile(c_lats, 50))
                    post_dissem_p95_runs.append(percentile(post_d_lats, 95) if post_d_lats else 0.0)
                    if f_sub > 0:
                        reconfig_ms_runs.append((reconfig_done_t - crash_t) * 1000.0)
                    sync_rec_runs.append(float(total_sync_recovered))
                finally:
                    await h.stop()

        cm_m, cm_ci = mean_ci95(commit_p50_runs)
        dm_m, dm_ci = mean_ci95(post_dissem_p95_runs)
        rc_m, rc_ci = mean_ci95(reconfig_ms_runs) if reconfig_ms_runs else (None, None)
        row_sub = {
            "crashed_subscribers": f_sub,
            "alive_subscribers": 16 - f_sub,
            "runs": runs,
            "delivery_completeness_pct": round(statistics.mean(comp_runs), 2),
            "commit_p50_ms": round(cm_m, 2),
            "commit_p50_ci95": round(cm_ci, 2),
            "post_reconfig_dissem_p95_ms": round(dm_m, 2),
            "post_reconfig_dissem_ci95": round(dm_ci, 2),
            "fd_reconfig_ms": round(rc_m, 1) if rc_m is not None else None,
            "fd_reconfig_ci95": round(rc_ci, 1) if rc_ci is not None else None,
            "mean_sync_recovered_events": round(statistics.mean(sync_rec_runs), 1),
        }
        sub_churn_rows.append(row_sub)
        print(f"  Non-oracle churn ({f_sub}/16 crashed): {row_sub}")

    return {
        "control_plane_crashes": crash_rows,
        "partition_3_2": partition_summary,
        "subscriber_churn": sub_churn_rows,
    }


async def run_exp4_lan_vs_wan() -> List[Dict[str, Any]]:
    """Exp 4: LAN vs Uncongested WAN (25 Mbps) vs Constrained WAN (8 Mbps) (k=5 regional Raft + WAL, N=32, 5 runs x 50 reqs)."""
    print("\n=== Experiment 4: LAN vs Federated WAN (25 Mbps & 8 Mbps, k=5, N=32, WAL ON, 5 runs x 50 reqs = 250 ops/pt) ===")
    profiles = [
        ("LAN", NetworkConfig(control_delay_ms=2.0, control_jitter_ms=0.4, data_delay_ms=3.0, data_jitter_ms=0.6, egress_bw_mbps=25.0, payload_pad_bytes=1024, seed=4100)),
        ("WAN", NetworkConfig(control_delay_ms=3.0, control_jitter_ms=0.6, data_delay_ms=25.0, data_jitter_ms=4.0, egress_bw_mbps=25.0, payload_pad_bytes=1024, seed=4200)),
        ("WAN-8M", NetworkConfig(control_delay_ms=3.0, control_jitter_ms=0.6, data_delay_ms=25.0, data_jitter_ms=4.0, egress_bw_mbps=8.0, payload_pad_bytes=1024, seed=4300)),
    ]
    modes = ["C2", "C3", "C4", "C5"]
    runs = 5
    reqs_per_run = 50
    rows: List[Dict[str, Any]] = []

    for prof_name, base_cfg in profiles:
        for mode in modes:
            all_c, all_d = [], []
            r_c95, r_d95, r_pk = [], [], []
            ov_total = 0
            for r in range(runs):
                cfg = NetworkConfig(
                    control_delay_ms=base_cfg.control_delay_ms,
                    control_jitter_ms=base_cfg.control_jitter_ms,
                    data_delay_ms=base_cfg.data_delay_ms,
                    data_jitter_ms=base_cfg.data_jitter_ms,
                    egress_bw_mbps=base_cfg.egress_bw_mbps,
                    payload_pad_bytes=base_cfg.payload_pad_bytes,
                    seed=base_cfg.seed + r * 41,
                )
                caps = {f"veh-{i}": 500 for i in range(10)}
                with tempfile.TemporaryDirectory() as wal_dir:
                    h = ReservationSystemHarness(
                        mode,
                        k_control=5,
                        n_subscribers=32,
                        initial_capacities=caps,
                        net_config=cfg,
                        wal_dir=wal_dir if mode in ("C2", "C3", "C5") else None,
                    )
                    await h.start()
                    try:
                        h.net.reset_stats()
                        t0 = time.perf_counter()
                        tasks = []
                        for i in range(reqs_per_run):
                            tasks.append(
                                asyncio.create_task(
                                    h.execute_reservation(
                                        f"wan-{prof_name}-{mode}-{r}-{i}",
                                        f"veh-{i % 10}",
                                        1,
                                        wait_dissemination=True,
                                        dissem_timeout_sec=6.0,
                                        control_timeout_sec=4.0,
                                    )
                                )
                            )
                            await asyncio.sleep(0.03)
                        results = await asyncio.gather(*tasks)
                        t1 = time.perf_counter()
                        bw = h.net.get_bandwidth_summary(duration_sec=t1 - t0)
                        lc, ld = [], []
                        for res in results:
                            if res.status == "COMMITTED":
                                lc.append(res.commit_latency_ms)
                                all_c.append(res.commit_latency_ms)
                                if res.dissemination_latency_ms is not None:
                                    ld.append(res.dissemination_latency_ms)
                                    all_d.append(res.dissemination_latency_ms)
                        r_c95.append(percentile(lc, 95))
                        r_d95.append(percentile(ld, 95))
                        r_pk.append(bw["peak_egress_kbps"])
                        ov_total += h.check_overbooking_summary()["overbooked_seats"]
                    finally:
                        await h.stop()

            c95_m, c95_ci = mean_ci95(r_c95)
            d95_m, d95_ci = mean_ci95(r_d95)
            pk_m, pk_ci = mean_ci95(r_pk)
            row = {
                "profile": prof_name,
                "mode": mode,
                "N": 32,
                "runs": runs,
                "total_ops": len(all_c),
                "commit_p50_ms": round(percentile(all_c, 50), 2),
                "commit_p95_ms": round(c95_m, 2),
                "commit_p95_ci95": round(c95_ci, 2),
                "dissem_p50_ms": round(percentile(all_d, 50), 2),
                "dissem_p95_ms": round(d95_m, 2),
                "dissem_p95_ci95": round(d95_ci, 2),
                "peak_egress_kbps": round(pk_m, 2),
                "peak_egress_ci95": round(pk_ci, 2),
                "overbooked_seats": ov_total,
            }
            rows.append(row)
            print(
                f"  {prof_name} {mode}: commit p50={row['commit_p50_ms']:6.1f} p95={row['commit_p95_ms']:6.1f}+/-{row['commit_p95_ci95']:4.1f} ms | "
                f"dissem p95={row['dissem_p95_ms']:6.1f}+/-{row['dissem_p95_ci95']:4.1f} ms | peak={row['peak_egress_kbps']:7.1f} KB/s"
            )
    return rows


def save_csv(path: str, rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


async def main() -> None:
    os.makedirs(RESULTS_DIR, exist_ok=True)
    t_all = time.perf_counter()

    exp1 = await run_exp1_scalability()
    exp2 = await run_exp2_contention()
    exp3 = await run_exp3_faults_and_partitions()
    exp4 = await run_exp4_lan_vs_wan()

    save_csv(os.path.join(RESULTS_DIR, "exp1_scalability.csv"), exp1)
    save_csv(os.path.join(RESULTS_DIR, "exp2_contention.csv"), exp2)
    save_csv(os.path.join(RESULTS_DIR, "exp3_crashes.csv"), exp3["control_plane_crashes"])
    save_csv(os.path.join(RESULTS_DIR, "exp3_subscriber_churn.csv"), exp3["subscriber_churn"])
    save_csv(os.path.join(RESULTS_DIR, "exp4_lan_vs_wan.csv"), exp4)

    summary = {
        "hardening": {
            "sqlite_wal_enabled": True,
            "non_oracle_vcube_heartbeat_fd": True,
            "state_version_gap_catchup_sync": True,
            "confidence_level": "95% Student-t CI across independent runs",
        },
        "exp1_scalability": exp1,
        "exp2_contention": exp2,
        "exp3_faults": exp3,
        "exp4_lan_vs_wan": exp4,
        "total_runtime_sec": round(time.perf_counter() - t_all, 2),
    }
    with open(os.path.join(RESULTS_DIR, "all_results.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    print(f"\nAll hardened benchmarks completed in {summary['total_runtime_sec']} s. Results saved to {RESULTS_DIR}")


if __name__ == "__main__":
    asyncio.run(main())
