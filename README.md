# VCube-PS-Fed Reproducible Prototype & Evaluation Suite

This repository contains the networked Python (`asyncio` + TCP + SQLite WAL) prototype and benchmark harness accompanying the paper:

> **VCube-PS-Fed: A Hybrid Control- and Data-Plane Architecture for Strongly Consistent Distributed Reservation Systems**

## Implemented Architectures

All five configurations run on the exact same TCP transport, NIC egress pacing model, fault/partition injector, and workload generator:

- **C1 (`VCube-PS Only`)**: Decentralized causal dissemination over dynamic VCube spanning trees without write consensus.
- **C2 (`Raft + Unicast`)**: $k$-node Raft control plane where the leader pushes committed updates directly to all $N$ subscribers ($O(N)$ leader egress fan-out).
- **C3 (`Raft + Central Broker`)**: $k$-node Raft control plane publishing committed updates to a centralized relay broker that fans out $O(N)$ to subscribers.
- **C4 (`VCube-AB`)**: Unified leaderless hierarchical atomic broadcast over VCube spanning trees across all $N$ participating nodes (inspired by Ruchel et al., LADC 2022).
- **C5 (`VCube-PS-Fed`, Proposed)**: $k$-node Raft control plane ($k=5$, idempotency table + `(term, log_index, state_version)` commit tags) decoupled from an $N$-node VCube-PS hypercube data plane ($O(\log N)$ per-node fan-out and self-reconfiguring spanning trees).

## Running Tests & Benchmarks

```bash
# 1. Verify safety invariants, idempotence, leader failover, 3|2 partition, and VCube reconfiguration
python3 tests/test_invariants.py

# 2. Run Experiments 1-4 (scalability N=4..64, contention sweep, crash/partition/churn, LAN vs WAN)
python3 experiments/run_benchmarks.py

# 3. Generate publication figures (PNG + PDF) into figures/ (or ../figures/ in workspace)
python3 experiments/generate_figures.py
```

Raw experimental outputs are written to `results/` (`exp1_scalability.csv`, `exp2_contention.csv`, `exp3_crashes.csv`, `exp3_subscriber_churn.csv`, `exp4_lan_vs_wan.csv`, and `all_results.json`).
