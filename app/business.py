"""UDP 旁路收发端点：业务接收/转发、镜像接收。

业务端口收到报文后**先**立即转发到落地端（fire-and-forget），**再**做业务
登记与镜像投递。镜像端口是独立 socket + 线程，只把副本交给抓包中心；两条
路径互不阻塞，抓包暂停或镜像队列满都不会拖慢业务转发。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any

import socket

from .collector import CaptureHub
from .protocol import PacketFormatError, parse_packet

RECV_BUFFER = 8 * 1024 * 1024


@dataclass(frozen=True)
class EndpointConfig:
    business_host: str = "0.0.0.0"
    business_port: int = 9100
    mirror_host: str = "0.0.0.0"
    mirror_port: int = 9101
    forward_host: str = "agent"
    forward_port: int = 9300


class _Stats:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.received = 0
        self.parse_errors = 0
        self.forwarded = 0
        self.forward_errors = 0
        self.max_forward_us = 0.0
        self.last_source_port: int | None = None
        self.last_business_id: int | None = None
        self.recent_ports: list[int] = []
        self.outcomes: dict[str, int] = {}

    def bump(self, name: str) -> None:
        with self._lock:
            setattr(self, name, getattr(self, name) + 1)

    def add_forward(self, latency_us: float) -> None:
        with self._lock:
            self.forwarded += 1
            if latency_us > self.max_forward_us:
                self.max_forward_us = latency_us

    def note_outcome(self, outcome: str) -> None:
        with self._lock:
            self.outcomes[outcome] = self.outcomes.get(outcome, 0) + 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "received": self.received,
                "parse_errors": self.parse_errors,
                "forwarded": self.forwarded,
                "forward_errors": self.forward_errors,
                "max_forward_us": round(self.max_forward_us, 1),
                "last_source_port": self.last_source_port,
                "last_business_id": self.last_business_id,
                "recent_ports": list(self.recent_ports[-16:]),
                "outcomes": dict(self.outcomes),
            }


def _bind_udp(host: str, port: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, RECV_BUFFER)
    except OSError:
        pass
    sock.bind((host, port))
    sock.settimeout(0.2)
    return sock


class BusinessEndpoint:
    """业务 UDP 接收 -> 立即转发 -> 登记 + 旁路投递镜像。"""

    def __init__(self, hub: CaptureHub, cfg: EndpointConfig):
        self.hub = hub
        self.cfg = cfg
        self.stats = _Stats()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._sock = _bind_udp(cfg.business_host, cfg.business_port)
        self._fwd = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._forward_enabled = bool(cfg.forward_host and cfg.forward_port)

    @property
    def port(self) -> int:
        return self._sock.getsockname()[1]

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop,
                                        name="business-udp", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._sock.close()
        self._fwd.close()
        if self._thread:
            self._thread.join(timeout=1.0)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            self._handle(data, addr)

    def _handle(self, data: bytes, addr: tuple[str, int]) -> None:
        with self.stats._lock:
            self.stats.received += 1
        try:
            pkt = parse_packet(data)
        except PacketFormatError:
            with self.stats._lock:
                self.stats.parse_errors += 1
            return

        # 1) 先转发：业务转发不依赖抓包侧、也不等任何队列。
        if self._forward_enabled:
            t0 = time.perf_counter()
            try:
                self._fwd.sendto(data, (self.cfg.forward_host,
                                        self.cfg.forward_port))
                self.stats.add_forward((time.perf_counter() - t0) * 1e6)
            except OSError:
                with self.stats._lock:
                    self.stats.forward_errors += 1

        # 2) 再登记 + 镜像投递（有界、不阻塞）。
        self.hub.record_business(
            round_token=pkt.round_token,
            source_port=addr[1],
            business_id=pkt.business_id,
            sample_id=pkt.sample_id,
            seq=pkt.seq,
            payload_len=pkt.payload_len,
        )
        with self.stats._lock:
            self.stats.last_source_port = addr[1]
            self.stats.last_business_id = pkt.business_id
            if addr[1] not in self.stats.recent_ports:
                self.stats.recent_ports.append(addr[1])


class MirrorEndpoint:
    """镜像 UDP 接收：校验后交给抓包中心，队列满只丢副本。"""

    def __init__(self, hub: CaptureHub, cfg: EndpointConfig):
        self.hub = hub
        self.cfg = cfg
        self.stats = _Stats()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._sock = _bind_udp(cfg.mirror_host, cfg.mirror_port)
        self.bad_packets = 0

    @property
    def port(self) -> int:
        return self._sock.getsockname()[1]

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop,
                                        name="mirror-udp", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._sock.close()
        if self._thread:
            self._thread.join(timeout=1.0)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            self._handle(data, addr)

    def _handle(self, data: bytes, addr: tuple[str, int]) -> None:
        with self.stats._lock:
            self.stats.received += 1
        try:
            pkt = parse_packet(data)
        except PacketFormatError:
            with self.stats._lock:
                self.stats.parse_errors += 1
            self.bad_packets += 1
            return
        outcome = self.hub.accept_mirror(
            round_token=pkt.round_token,
            source_port=addr[1],
            business_id=pkt.business_id,
            sample_id=pkt.sample_id,
            seq=pkt.seq,
            payload_len=pkt.payload_len,
        )
        self.stats.note_outcome(outcome)
        with self.stats._lock:
            self.stats.last_source_port = addr[1]
            self.stats.last_business_id = pkt.business_id
            if addr[1] not in self.stats.recent_ports:
                self.stats.recent_ports.append(addr[1])

    def snapshot(self) -> dict[str, Any]:
        snap = self.stats.snapshot()
        snap["bad_packets"] = self.bad_packets
        return snap
