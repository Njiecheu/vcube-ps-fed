"""Generate authentic academic / camera-ready figures (PNG + PDF) styled after IEEE/ACM/USENIX pgfplots & TikZ."""

from __future__ import annotations

import json
import math
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as patches
import numpy as np

PROTO_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BASE_DIR = os.path.dirname(PROTO_DIR)
RESULTS_JSON = os.path.join(PROTO_DIR, "results", "all_results.json")
FIG_DIR = os.path.join(BASE_DIR, "figures") if os.path.isdir(os.path.join(BASE_DIR, "figures")) else os.path.join(PROTO_DIR, "figures")

# Authentic LaTeX / IEEE / pgfplots serif typography and restrained styling
plt.rcParams.update({
    "font.family": "serif",
    "font.serif": ["Liberation Serif", "Nimbus Roman", "STIXGeneral", "DejaVu Serif"],
    "mathtext.fontset": "stix",
    "font.size": 8.8,
    "axes.titlesize": 9.2,
    "axes.titleweight": "normal",
    "axes.labelsize": 8.8,
    "legend.fontsize": 8.0,
    "xtick.labelsize": 8.2,
    "ytick.labelsize": 8.2,
    "axes.edgecolor": "#222222",
    "axes.linewidth": 0.75,
    "xtick.major.width": 0.7,
    "ytick.major.width": 0.7,
    "xtick.direction": "out",
    "ytick.direction": "out",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "axes.grid.axis": "y",
    "grid.color": "#BDBDBD",
    "grid.alpha": 0.45,
    "grid.linestyle": ":",
    "grid.linewidth": 0.55,
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
})

# Print-safe, colorblind-friendly muted scientific palette + distinct linestyles & hollow/filled markers
STYLES = {
    "C1": {"color": "#666666", "ls": ":",              "marker": "x", "mfc": "#666666", "lw": 1.25, "ms": 4.8, "label": "C1: VCube-PS only (causal)"},
    "C2": {"color": "#A62626", "ls": "--",             "marker": "s", "mfc": "white",   "lw": 1.35, "ms": 4.8, "label": "C2: Raft + unicast"},
    "C3": {"color": "#B87314", "ls": "-.",             "marker": "^", "mfc": "white",   "lw": 1.35, "ms": 5.2, "label": "C3: Raft + central broker"},
    "C4": {"color": "#6B4C9A", "ls": (0, (3, 1.5)),    "marker": "D", "mfc": "white",   "lw": 1.35, "ms": 4.6, "label": "C4: VCube-AB (unified)"},
    "C5": {"color": "#1B4F72", "ls": "-",              "marker": "o", "mfc": "#1B4F72", "lw": 1.85, "ms": 5.2, "label": "C5: VCube-PS-Fed (ours)"},
}


def save_fig(fig: plt.Figure, name: str) -> None:
    os.makedirs(FIG_DIR, exist_ok=True)
    fig.savefig(os.path.join(FIG_DIR, f"{name}.png"), dpi=350, bbox_inches="tight", facecolor="white")
    fig.savefig(os.path.join(FIG_DIR, f"{name}.pdf"), bbox_inches="tight", facecolor="white")
    plt.close(fig)


def make_architecture_figure() -> None:
    """TikZ-style monochrome + navy technical schematic with an explicit VCube virtual hypercube graph."""
    fig, ax = plt.subplots(figsize=(10.2, 4.55))
    ax.set_xlim(0, 10.2)
    ax.set_ylim(0, 4.55)
    ax.axis("off")

    INK = "#1A1A1A"
    MUTED = "#555555"
    NAVY = "#1B4F72"
    BG_LIGHT = "#F8F9FA"
    BG_NAVY = "#EEF3F7"

    def rect(x, y, w, h, title, subtitle="", fc="white", ec=INK, lw=0.9, title_color=INK, mono_sub=False, title_size=8.4):
        box = patches.Rectangle((x, y), w, h, facecolor=fc, edgecolor=ec, linewidth=lw, zorder=3)
        ax.add_patch(box)
        if subtitle:
            ax.text(x + w / 2, y + h * 0.67, title, ha="center", va="center",
                    fontweight="bold", color=title_color, fontsize=title_size, zorder=4)
            ax.text(x + w / 2, y + h * 0.27, subtitle, ha="center", va="center",
                    color=MUTED, fontsize=title_size - 1.4,
                    fontfamily="monospace" if mono_sub else "serif", zorder=4)
        else:
            ax.text(x + w / 2, y + h / 2, title, ha="center", va="center",
                    fontweight="bold", color=title_color, fontsize=title_size, zorder=4)

    dy = 0.26  # vertical lift to accommodate clean local-read path below planes

    # Outer dashed plane frames (clean sharp academic containers)
    ax.add_patch(patches.Rectangle((2.35, 0.22 + dy), 3.90, 3.68, facecolor=BG_LIGHT, edgecolor="#444444", lw=0.85, ls="--", zorder=1))
    ax.text(2.43, 4.00 + dy, "Control Plane: Raft Quorum ($k = 5$)", ha="left", va="bottom",
            fontsize=8.8, fontweight="bold", color=INK)

    ax.add_patch(patches.Rectangle((6.70, 0.22 + dy), 3.35, 3.68, facecolor=BG_NAVY, edgecolor=NAVY, lw=0.95, ls="--", zorder=1))
    ax.text(6.78, 4.00 + dy, "Data Plane: VCube-PS Hypercube ($N \\gg k$)", ha="left", va="bottom",
            fontsize=8.8, fontweight="bold", color=NAVY)

    # Left: Clients & Gateway
    rect(0.12, 2.52 + dy, 1.78, 0.92, "Clients / Agencies", "Concurrent writes\n& local reads", fc="white")
    rect(0.12, 0.56 + dy, 1.78, 0.96, "Ingress Gateway", "Idempotent routing\n(req_id)", fc="white")

    # Control Plane: Raft Leader + SQLite WAL + 4 Followers
    rect(2.58, 1.98 + dy, 1.65, 1.04, "Raft Leader", "Capacity check +\nidempotency table", fc="white", ec=INK, lw=1.05)
    rect(2.58, 0.44 + dy, 1.65, 0.86, "SQLite WAL", "Durable log & version\n(per Raft replica)", fc="#F1F3F5", ec="#333333", lw=0.85)

    follower_ys = [2.94 + dy, 2.22 + dy, 1.50 + dy, 0.78 + dy]
    for idx, fy in enumerate(follower_ys, start=1):
        rect(4.85, fy, 1.18, 0.46, f"Follower {idx}", "", fc="white", ec="#444444", lw=0.8, title_size=7.9)
        ax.annotate("", xy=(4.83, fy + 0.23), xytext=(4.24, 2.50 + dy),
                    arrowprops=dict(arrowstyle="-|>", color="#444444", lw=0.75, shrinkA=0, shrinkB=0), zorder=4)
    ax.text(5.44, 0.48 + dy, "AppendEntries + WAL\n(majority quorum)", ha="center", va="center",
            fontsize=6.9, style="italic", color=MUTED)

    # Data Plane: Actual Virtual Hypercube Schematic (Q3 = 8-node spanning tree embedded in cube)
    cube_coords = {
        0: (7.38, 2.95 + dy),  # 000 (Root r)
        1: (8.62, 2.95 + dy),  # 001 (dim 1)
        2: (7.38, 1.92 + dy),  # 010 (dim 2)
        3: (8.62, 1.92 + dy),  # 011
        4: (8.05, 3.34 + dy),  # 100 (dim 3)
        5: (9.29, 3.34 + dy),  # 101
        6: (8.05, 2.31 + dy),  # 110
        7: (9.29, 2.31 + dy),  # 111
    }
    all_cube_edges = [
        (0, 1), (0, 2), (1, 3), (2, 3),
        (4, 5), (4, 6), (5, 7), (6, 7),
        (0, 4), (1, 5), (2, 6), (3, 7),
    ]
    tree_edges = [(0, 1), (0, 2), (2, 3), (0, 4), (4, 5), (4, 6), (6, 7)]

    for u, v in all_cube_edges:
        x1, y1 = cube_coords[u]
        x2, y2 = cube_coords[v]
        if (u, v) not in tree_edges:
            ax.plot([x1, x2], [y1, y2], color="#9AA5B1", lw=0.7, ls=":", zorder=2)

    for u, v in tree_edges:
        x1, y1 = cube_coords[u]
        x2, y2 = cube_coords[v]
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                    arrowprops=dict(arrowstyle="-|>", color=NAVY, lw=1.15, shrinkA=9, shrinkB=9), zorder=4)

    for idx, (cx, cy) in cube_coords.items():
        is_root = idx == 0
        circ = patches.Circle((cx, cy), radius=0.175,
                              facecolor=NAVY if is_root else "white",
                              edgecolor=NAVY, lw=1.05 if is_root else 0.85, zorder=5)
        ax.add_patch(circ)
        lbl = f"{idx:03b}"
        ax.text(cx, cy, lbl, ha="center", va="center",
                fontsize=6.5, fontfamily="monospace", fontweight="bold" if is_root else "normal",
                color="white" if is_root else INK, zorder=6)

    ax.text(8.38, 1.56 + dy, "Dynamic spanning tree over $c(i, s)$\n($O(\\log N)$ fan-out; PING/PONG FD + SYNC_REQ)",
            ha="center", va="center", fontsize=7.0, color=NAVY, style="italic")

    # Bottom subscriber summary box inside Data Plane
    rect(6.92, 0.42 + dy, 2.92, 0.78, "Federated Subscribers ($N$ Agencies)",
         "Local caches, portals, dashboards\nordered by state_version + (term, idx)",
         fc="white", ec=NAVY, lw=0.85, title_color=NAVY, title_size=7.9)
    ax.annotate("", xy=(8.38, 1.22 + dy), xytext=(8.38, 1.40 + dy),
                arrowprops=dict(arrowstyle="-|>", color=NAVY, lw=0.9), zorder=4)

    # Arrows: Client -> Gateway -> Leader -> WAL
    ax.annotate("", xy=(1.01, 1.55 + dy), xytext=(1.01, 2.50 + dy),
                arrowprops=dict(arrowstyle="-|>", color=INK, lw=0.95), zorder=4)
    ax.text(0.95, 2.02 + dy, "reserve(req_id, v, s)", ha="right", va="center",
            fontsize=6.9, fontfamily="monospace", color=INK)

    # Orthogonal connector Gateway -> Leader
    ax.plot([1.90, 2.16, 2.16], [1.04 + dy, 1.04 + dy, 2.50 + dy], color=INK, lw=0.95, zorder=4)
    ax.annotate("", xy=(2.56, 2.50 + dy), xytext=(2.15, 2.50 + dy),
                arrowprops=dict(arrowstyle="-|>", color=INK, lw=0.95), zorder=4)
    ax.text(2.16, 1.76 + dy, "forward\nwrite", ha="center", va="center", fontsize=6.9, color=INK,
            bbox=dict(boxstyle="square,pad=0.15", fc="white", ec="none"), zorder=5)

    ax.annotate("", xy=(3.40, 1.32 + dy), xytext=(3.40, 1.96 + dy),
                arrowprops=dict(arrowstyle="-|>", color="#333333", lw=0.9), zorder=4)
    ax.text(3.48, 1.64 + dy, "WAL persist", ha="left", va="center", fontsize=6.9, color=MUTED)

    # Clean routed handoff arrow: Raft Leader -> VCube Root (000)
    ax.plot([3.40, 3.40, 6.48, 6.48], [3.02 + dy, 3.54 + dy, 3.54 + dy, 2.95 + dy], color=NAVY, lw=1.25, zorder=4)
    ax.annotate("", xy=(7.19, 2.95 + dy), xytext=(6.47, 2.95 + dy),
                arrowprops=dict(arrowstyle="-|>", color=NAVY, lw=1.25), zorder=4)
    ax.text(4.92, 3.63 + dy, "Committed event + (term, idx, ver) [ROOT_ACK]",
            ha="center", va="bottom", fontsize=6.8, fontfamily="monospace", color=NAVY, fontweight="bold",
            bbox=dict(boxstyle="square,pad=0.12", fc="white", ec="none", alpha=0.92), zorder=5)

    # Clean routed local-read path below the planes: Gateway <-> Federated Subscribers
    ax.plot([1.01, 1.01, 8.38], [0.56 + dy, 0.30, 0.30], color="#5A6A7A", lw=0.85, ls="--", zorder=3)
    ax.annotate("", xy=(8.38, 0.42 + dy), xytext=(8.38, 0.30),
                arrowprops=dict(arrowstyle="<|-|>", color="#5A6A7A", lw=0.85, ls="--"), zorder=3)
    ax.text(4.70, 0.30, "Local committed inventory reads (cached / stale_possible on quorum loss)",
            ha="center", va="center", fontsize=6.8, style="italic", color="#445566",
            bbox=dict(boxstyle="square,pad=0.14", fc="white", ec="none"), zorder=5)

    # Compact legend strip at very bottom
    ax.plot([0.15, 0.45], [0.06, 0.06], color=NAVY, lw=1.2)
    ax.text(0.52, 0.06, "Active spanning-tree edge", ha="left", va="center", fontsize=7.2, color=MUTED)
    ax.plot([2.55, 2.85], [0.06, 0.06], color="#9AA5B1", lw=0.8, ls=":")
    ax.text(2.92, 0.06, "Backup hypercube link (failover)", ha="left", va="center", fontsize=7.2, color=MUTED)
    ax.add_patch(patches.Circle((5.65, 0.06), radius=0.06, facecolor=NAVY, edgecolor=NAVY))
    ax.text(5.77, 0.06, "Active VCube-PS root (failover on ACK timeout)", ha="left", va="center", fontsize=7.2, color=MUTED)

    save_fig(fig, "fig_architecture")
    if os.path.isdir(os.path.join(BASE_DIR, "figures")):
        src = os.path.join(FIG_DIR, "fig_architecture.png")
        with open(src, "rb") as f_in, open(os.path.join(BASE_DIR, "ps.png"), "wb") as f_out:
            f_out.write(f_in.read())


def make_scalability_figure(exp1: list) -> None:
    """3-panel pgfplots-style scaling plot on log2(N) axis with 95% Student-t CI whiskers."""
    fig, axes = plt.subplots(1, 3, figsize=(10.4, 3.10))
    ns = sorted(list({r["N"] for r in exp1}))
    xs = [math.log2(n) for n in ns]
    modes = ["C1", "C2", "C3", "C4", "C5"]

    for mode in modes:
        st = STYLES[mode]
        sub = {r["N"]: r for r in exp1 if r["mode"] == mode}
        c_p95 = [sub[n]["commit_p95_ms"] for n in ns]
        c_ci = [sub[n].get("commit_p95_ci95", 0.0) for n in ns]
        d_p95 = [sub[n]["dissem_p95_ms"] for n in ns]
        d_ci = [sub[n].get("dissem_p95_ci95", 0.0) for n in ns]
        egress = [sub[n]["peak_egress_kbps"] for n in ns]
        e_ci = [sub[n].get("peak_egress_ci95", 0.0) for n in ns]

        kw = dict(
            color=st["color"], linestyle=st["ls"], marker=st["marker"],
            markerfacecolor=st["mfc"], markeredgecolor=st["color"], markeredgewidth=0.9,
            linewidth=st["lw"], markersize=st["ms"], elinewidth=0.8, capsize=2.0, capthick=0.75,
            label=st["label"], zorder=5 if mode == "C5" else 3,
        )
        axes[0].errorbar(xs, c_p95, yerr=c_ci, **kw)
        axes[1].errorbar(xs, d_p95, yerr=d_ci, **kw)
        axes[2].errorbar(xs, egress, yerr=e_ci, **kw)

    axes[0].set_title("(a) Write commit latency (p95, log)", pad=7)
    axes[0].set_ylabel("Latency (ms, log scale)")
    axes[0].set_yscale("log")
    axes[0].set_ylim(1.4, 1150)
    axes[0].set_yticks([2, 5, 10, 20, 50, 100, 200, 500, 1000])
    axes[0].set_yticklabels(["2", "5", "10", "20", "50", "100", "200", "500", "1000"])
    axes[0].minorticks_off()

    axes[1].set_title("(b) Full-fleet dissemination (p95, log)", pad=7)
    axes[1].set_ylabel("End-to-end latency (ms, log scale)")
    axes[1].set_yscale("log")
    axes[1].set_ylim(8, 1250)
    axes[1].set_yticks([10, 20, 50, 100, 200, 500, 1000])
    axes[1].set_yticklabels(["10", "20", "50", "100", "200", "500", "1000"])
    axes[1].minorticks_off()

    axes[2].set_title("(c) Peak bottleneck egress", pad=7)
    axes[2].set_ylabel("Bandwidth (KB/s)")
    axes[2].set_ylim(bottom=-90, top=3250)

    for ax in axes:
        ax.set_xlabel("Data-plane subscribers $N$ ($\\log_2$ scale)")
        ax.set_xticks(xs)
        ax.set_xticklabels([str(n) for n in ns])
        ax.margins(x=0.07)

    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 1.11),
               ncol=5, frameon=False, columnspacing=1.1, handletextpad=0.45, handlelength=2.1)
    fig.tight_layout(w_pad=1.6)
    save_fig(fig, "fig_scalability")


def make_contention_figure(exp2: list) -> None:
    """Clean scientific contention sweep plot with vertical capacity threshold reference."""
    fig, ax = plt.subplots(figsize=(5.3, 3.05))
    cs = sorted(list({r["concurrency"] for r in exp2}))

    sub_c1 = {r["concurrency"]: r for r in exp2 if r["mode"] == "C1"}
    sub_c5 = {r["concurrency"]: r for r in exp2 if r["mode"] == "C5"}

    y1 = [sub_c1[c]["overbooking_rate_pct"] for c in cs]
    e1 = [sub_c1[c].get("overbooking_rate_ci95", 0.0) for c in cs]
    y5 = [sub_c5[c]["overbooking_rate_pct"] for c in cs]

    ax.axvline(10, color="#555555", linestyle="--", linewidth=0.85, zorder=2)
    ax.text(10.55, 68.5, "$c = C$ (capacity\nthreshold = 10)", fontsize=7.6, color="#444444", style="italic", va="top")

    ax.errorbar(cs, y1, yerr=e1, color="#A62626", linestyle="--", marker="o",
                markerfacecolor="white", markeredgecolor="#A62626", markeredgewidth=1.0,
                linewidth=1.5, markersize=5.2, elinewidth=0.85, capsize=2.2,
                label="C1: VCube-PS only (causal)", zorder=4)
    ax.plot(cs, y5, color="#1B4F72", linestyle="-", marker="s",
            markerfacecolor="#1B4F72", markeredgecolor="#1B4F72",
            linewidth=1.7, markersize=4.8,
            label="C2\u2013C5: strongly consistent (0.0%)", zorder=5)

    ax.set_xlabel("Concurrent conflicting requests ($c$)")
    ax.set_ylabel("Overbooking rate (% of committed seats)")
    ax.set_xticks(cs)
    ax.set_ylim(-4, 76)
    ax.set_xlim(2.5, 33.5)
    ax.legend(loc="center right", bbox_to_anchor=(0.99, 0.25), frameon=True,
              facecolor="white", edgecolor="#DDDDDD", framealpha=0.96, handlelength=2.2)
    fig.tight_layout()
    save_fig(fig, "fig_contention")


def make_faults_wan_figure(exp3: dict, exp4: list) -> None:
    """Print-safe hatched bar charts for fault resilience and uncongested vs constrained WAN."""
    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(10.6, 3.35),
                                        gridspec_kw={"width_ratios": [1.0, 1.0, 1.0]})

    # Panel (a): Separated Write Availability vs Stale-Committed Read Availability
    crashes = exp3["control_plane_crashes"]
    fs = [r["f_lost"] for r in crashes]
    aw = [r["steady_write_avail_pct"] for r in crashes]
    ar = [r["steady_read_avail_pct"] for r in crashes]
    x = np.arange(len(fs))
    w = 0.35

    b1 = ax1.bar(x - w / 2, aw, width=w, color="#1B4F72", edgecolor="#1A1A1A", linewidth=0.7,
                 label="Write avail. $A_W$ (quorum)", zorder=3)
    b2 = ax1.bar(x + w / 2, ar, width=w, color="#D5DCE4", edgecolor="#1A1A1A", linewidth=0.7,
                 hatch="///", label="Read avail. $A_R$ (cached)", zorder=3)

    for rect in list(b1) + list(b2):
        h = rect.get_height()
        ax1.text(rect.get_x() + rect.get_width() / 2, h + 2.2, f"{h:.0f}%",
                 ha="center", va="bottom", fontsize=7.0, color="#1A1A1A")

    ax1.axvline(2.5, color="#666666", linestyle="--", linewidth=0.85, zorder=2)
    ax1.text(2.42, 114.5, "Quorum\nintact", ha="right", va="bottom", fontsize=6.9, style="italic", color="#444444")
    ax1.text(2.58, 114.5, "Quorum\nlost", ha="left", va="bottom", fontsize=6.9, style="italic", color="#8B1E1E")

    ax1.set_xticks(x)
    ax1.set_xticklabels([f"$f={f}$\n({5-f}/5)" for f in fs], fontsize=7.6)
    ax1.set_yticks([0, 20, 40, 60, 80, 100])
    ax1.set_ylim(0, 148)
    ax1.set_ylabel("Steady-state availability (%)")
    ax1.set_title("(a) Crash resilience ($k = 5$)", pad=7)
    ax1.legend(loc="upper left", frameon=False, fontsize=7.1, ncol=1, borderaxespad=0.25)

    # Helper for WAN panels (b) uncongested 25 Mbps and (c) constrained 8 Mbps
    modes = ["C2", "C3", "C4", "C5"]
    xm = np.arange(len(modes))
    y_top = 640

    def plot_wan_panel(ax, profile: str, title: str, xlabels: list[str], show_ylabel: bool, show_legend: bool):
        wan_commit = [next(r["commit_p95_ms"] for r in exp4 if r["profile"] == profile and r["mode"] == m) for m in modes]
        wan_commit_ci = [next(r.get("commit_p95_ci95", 0.0) for r in exp4 if r["profile"] == profile and r["mode"] == m) for m in modes]
        wan_dissem = [next(r["dissem_p95_ms"] for r in exp4 if r["profile"] == profile and r["mode"] == m) for m in modes]
        wan_dissem_ci = [next(r.get("dissem_p95_ci95", 0.0) for r in exp4 if r["profile"] == profile and r["mode"] == m) for m in modes]

        wb1 = ax.bar(xm - w / 2, wan_commit, yerr=wan_commit_ci, capsize=2.2, width=w,
                     color="#C2882A", edgecolor="#1A1A1A", linewidth=0.7,
                     error_kw=dict(ecolor="#1A1A1A", elinewidth=0.75, capthick=0.7),
                     label="Write commit p95 (95% CI)", zorder=3)
        wb2 = ax.bar(xm + w / 2, wan_dissem, yerr=wan_dissem_ci, capsize=2.2, width=w,
                     color="#4C78A8", edgecolor="#1A1A1A", linewidth=0.7, hatch="///",
                     error_kw=dict(ecolor="#1A1A1A", elinewidth=0.75, capthick=0.7),
                     label="Full dissem. p95 (95% CI)", zorder=3)

        for rect, ci in list(zip(wb1, wan_commit_ci)) + list(zip(wb2, wan_dissem_ci)):
            h = rect.get_height()
            ax.text(rect.get_x() + rect.get_width() / 2, h + ci + 9, f"{h:.0f}",
                    ha="center", va="bottom", fontsize=7.0, color="#1A1A1A")

        ax.set_xticks(xm)
        ax.set_xticklabels(xlabels, fontsize=7.5)
        ax.set_ylim(0, y_top)
        ax.set_yticks([0, 100, 200, 300, 400, 500, 600])
        if show_ylabel:
            ax.set_ylabel("Latency (ms)")
        ax.set_title(title, pad=7)
        if show_legend:
            ax.legend(loc="upper left", frameon=False, fontsize=7.1, borderaxespad=0.25)

    plot_wan_panel(
        ax2, "WAN", "(b) WAN uncongested (25 Mbps)",
        ["C2\nUnicast", "C3\nBroker", "C4\nVCube-AB", "C5\nOurs"],
        show_ylabel=True, show_legend=True,
    )
    plot_wan_panel(
        ax3, "WAN-8M", "(c) WAN constrained (8 Mbps)",
        ["C2*\n(24% ok)", "C3\nBroker", "C4\nVCube-AB", "C5\nOurs"],
        show_ylabel=False, show_legend=False,
    )
    ax3.text(0.03, 0.96, "*C2 drops 76% of writes\n (leader uplink saturated)",
             transform=ax3.transAxes, ha="left", va="top",
             fontsize=6.9, style="italic", color="#8B1E1E")

    fig.tight_layout(w_pad=1.4)
    save_fig(fig, "fig_faults_wan")


def main() -> None:
    make_architecture_figure()
    with open(RESULTS_JSON, "r", encoding="utf-8") as f:
        data = json.load(f)
    make_scalability_figure(data["exp1_scalability"])
    make_contention_figure(data["exp2_contention"])
    make_faults_wan_figure(data["exp3_faults"], data["exp4_lan_vs_wan"])
    print(f"Generated refined academic figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
