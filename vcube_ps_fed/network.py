"""Real asynchronous TCP transport with configurable link emulation, fault injection, and telemetry."""

from __future__ import annotations

import asyncio
import json
import random
import struct
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, Optional, Set, Tuple

HEADER_FMT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FMT)


@dataclass
class NetworkConfig:
    """Link and NIC parameters for realistic LAN/WAN federated evaluation."""
    control_delay_ms: float = 1.5      # One-way propagation delay inside Raft control plane
    control_jitter_ms: float = 0.4
    data_delay_ms: float = 2.0         # One-way propagation delay on data-plane / inter-agency links
    data_jitter_ms: float = 0.5
    egress_bw_mbps: float = 20.0       # Per-node NIC egress capacity (Mbps); 0 disables pacing
    payload_pad_bytes: int = 1024      # Realistic reservation event metadata payload size (bytes)
    seed: int = 42


@dataclass
class NodeTrafficStats:
    bytes_sent: int = 0
    bytes_recv: int = 0
    msgs_sent: int = 0
    msgs_recv: int = 0


class NetworkFaultController:
    """Controls node crashes, asymmetric/symmetric partitions, and traffic telemetry."""

    def __init__(self, config: NetworkConfig) -> None:
        self.config = config
        self.rng = random.Random(config.seed)
        self.crashed: Set[str] = set()
        self.partitions: list[Set[str]] = []  # If non-empty, nodes communicate only within same group
        self.addresses: Dict[str, Tuple[str, int]] = {}
        self.node_roles: Dict[str, str] = {}  # "control" | "data" | "broker"
        self.stats: Dict[str, NodeTrafficStats] = {}
        self.start_time: float = time.perf_counter()

    def register(self, node_id: str, host: str, port: int, role: str) -> None:
        self.addresses[node_id] = (host, port)
        self.node_roles[node_id] = role
        self.stats.setdefault(node_id, NodeTrafficStats())

    def reset_stats(self) -> None:
        self.start_time = time.perf_counter()
        for nid in list(self.stats.keys()):
            self.stats[nid] = NodeTrafficStats()

    def crash(self, node_id: str) -> None:
        self.crashed.add(node_id)

    def recover(self, node_id: str) -> None:
        self.crashed.discard(node_id)

    def is_crashed(self, node_id: str) -> bool:
        return node_id in self.crashed

    def set_partition(self, groups: list[Set[str]]) -> None:
        self.partitions = [set(g) for g in groups]

    def heal_partition(self) -> None:
        self.partitions = []

    def can_communicate(self, src: str, dst: str) -> bool:
        if src in self.crashed or dst in self.crashed:
            return False
        if not self.partitions:
            return True
        src_grp = None
        dst_grp = None
        for idx, grp in enumerate(self.partitions):
            if src in grp:
                src_grp = idx
            if dst in grp:
                dst_grp = idx
        if src_grp is None or dst_grp is None:
            return True
        return src_grp == dst_grp

    def sample_delay_sec(self, src: str, dst: str) -> float:
        r_src = self.node_roles.get(src, "data")
        r_dst = self.node_roles.get(dst, "data")
        if r_src == "control" and r_dst == "control":
            base = self.config.control_delay_ms
            jitter = self.config.control_jitter_ms
        else:
            base = self.config.data_delay_ms
            jitter = self.config.data_jitter_ms
        delay_ms = max(0.1, base + self.rng.uniform(-jitter, jitter))
        return delay_ms / 1000.0

    def record_send(self, src: str, nbytes: int) -> None:
        st = self.stats.setdefault(src, NodeTrafficStats())
        st.bytes_sent += nbytes
        st.msgs_sent += 1

    def record_recv(self, dst: str, nbytes: int) -> None:
        st = self.stats.setdefault(dst, NodeTrafficStats())
        st.bytes_recv += nbytes
        st.msgs_recv += 1

    def get_bandwidth_summary(self, duration_sec: Optional[float] = None) -> Dict[str, Any]:
        dur = duration_sec if duration_sec and duration_sec > 0 else max(1e-6, time.perf_counter() - self.start_time)
        per_node_kbps: Dict[str, float] = {}
        per_node_msgs: Dict[str, int] = {}
        total_bytes = 0
        total_msgs = 0
        for nid, st in self.stats.items():
            # KB/s (1024 bytes = 1 KB)
            per_node_kbps[nid] = (st.bytes_sent / 1024.0) / dur
            per_node_msgs[nid] = st.msgs_sent
            total_bytes += st.bytes_sent
            total_msgs += st.msgs_sent
        peak_node = max(per_node_kbps.items(), key=lambda kv: kv[1]) if per_node_kbps else ("none", 0.0)
        mean_kbps = (total_bytes / 1024.0) / dur / max(1, len(self.stats))
        return {
            "duration_sec": dur,
            "total_bytes_sent": total_bytes,
            "total_msgs_sent": total_msgs,
            "mean_egress_kbps": mean_kbps,
            "peak_egress_node": peak_node[0],
            "peak_egress_kbps": peak_node[1],
            "per_node_kbps": per_node_kbps,
            "per_node_msgs": per_node_msgs,
        }


MessageHandler = Callable[[Dict[str, Any]], Awaitable[None]]


class TCPNodeEndpoint:
    """Real loopback TCP server + persistent pooled client connections with NIC egress pacing."""

    def __init__(self, node_id: str, role: str, net: NetworkFaultController, handler: MessageHandler) -> None:
        self.node_id = node_id
        self.role = role
        self.net = net
        self.handler = handler
        self._server: Optional[asyncio.AbstractServer] = None
        self._writers: Dict[str, asyncio.StreamWriter] = {}
        self._accepted_writers: Set[asyncio.StreamWriter] = set()
        self._conn_locks: Dict[str, asyncio.Lock] = {}
        self._write_locks: Dict[str, asyncio.Lock] = {}
        self._egress_lock = asyncio.Lock()
        self._next_egress_free: float = 0.0
        self._closed = False
        self._tasks: Set[asyncio.Task[Any]] = set()
        self.host = "127.0.0.1"
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, self.host, 0, backlog=256)
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
        self.net.register(self.node_id, self.host, self.port, self.role)

    async def stop(self) -> None:
        self._closed = True
        for t in list(self._tasks):
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        for w in list(self._writers.values()):
            try:
                w.close()
                await w.wait_closed()
            except Exception:
                pass
        self._writers.clear()
        for w in list(self._accepted_writers):
            try:
                w.close()
                await w.wait_closed()
            except Exception:
                pass
        self._accepted_writers.clear()
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._accepted_writers.add(writer)
        try:
            while not self._closed:
                header = await reader.readexactly(HEADER_SIZE)
                (length,) = struct.unpack(HEADER_FMT, header)
                payload = await reader.readexactly(length)
                msg = json.loads(payload.decode("utf-8"))
                src = msg.get("src", "")
                if not self.net.can_communicate(src, self.node_id):
                    continue
                self.net.record_recv(self.node_id, HEADER_SIZE + length)
                delay = self.net.sample_delay_sec(src, self.node_id)
                task = asyncio.create_task(self._deliver_after_delay(msg, delay))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            pass
        finally:
            self._accepted_writers.discard(writer)
            try:
                writer.close()
            except Exception:
                pass

    async def _deliver_after_delay(self, msg: Dict[str, Any], delay: float) -> None:
        try:
            if delay > 0:
                await asyncio.sleep(delay)
            if self._closed or self.net.is_crashed(self.node_id):
                return
            await self.handler(msg)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            import sys
            print(f"[ERROR] {self.node_id} handler failed on {msg.get('type')}: {exc!r}", file=sys.stderr)

    async def _get_writer(self, dst: str) -> Optional[asyncio.StreamWriter]:
        if dst in self._writers:
            w = self._writers[dst]
            if not w.is_closing():
                return w
            self._writers.pop(dst, None)
        addr = self.net.addresses.get(dst)
        if addr is None:
            return None
        lock = self._conn_locks.setdefault(dst, asyncio.Lock())
        async with lock:
            if dst in self._writers and not self._writers[dst].is_closing():
                return self._writers[dst]
            try:
                _, writer = await asyncio.open_connection(addr[0], addr[1])
                self._writers[dst] = writer
                return writer
            except OSError:
                return None

    async def send(self, dst: str, msg: Dict[str, Any], pad_payload: bool = False) -> bool:
        """Serialize frame over node NIC egress and write to real TCP socket."""
        if self._closed or self.net.is_crashed(self.node_id):
            return False
        msg_copy = dict(msg)
        msg_copy["src"] = self.node_id
        if pad_payload and self.net.config.payload_pad_bytes > 0 and "_pad" not in msg_copy:
            msg_copy["_pad"] = "x" * self.net.config.payload_pad_bytes

        raw = json.dumps(msg_copy, separators=(",", ":")).encode("utf-8")
        frame = struct.pack(HEADER_FMT, len(raw)) + raw
        nbytes = len(frame)

        # Realistic NIC egress serialization pacing
        bw_mbps = self.net.config.egress_bw_mbps
        if bw_mbps > 0:
            ser_sec = (nbytes * 8.0) / (bw_mbps * 1_000_000.0)
            async with self._egress_lock:
                now = time.perf_counter()
                start = max(now, self._next_egress_free)
                self._next_egress_free = start + ser_sec
                wait_time = start - now
            if wait_time > 0:
                await asyncio.sleep(wait_time)

        if self._closed or not self.net.can_communicate(self.node_id, dst):
            return False

        wlock = self._write_locks.setdefault(dst, asyncio.Lock())
        async with wlock:
            writer = await self._get_writer(dst)
            if writer is None:
                return False
            try:
                writer.write(frame)
                await writer.drain()
                self.net.record_send(self.node_id, nbytes)
                return True
            except (ConnectionResetError, BrokenPipeError, OSError, AssertionError):
                self._writers.pop(dst, None)
                return False
