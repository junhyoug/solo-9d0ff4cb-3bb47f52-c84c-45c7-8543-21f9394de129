"""内置收发端 agent（agent 容器）。

* ``SampleSender``：按值班员指定的源端口绑定 UDP socket，构造样例报文，
  复制两份分别发往 console 的业务端口（实际上游）与镜像端口（旁路）。
  可模拟"遥测丢包"：清单里存在但根本不发出（``skip_every`` / ``skip_ids``）。
* ``Sink``：接收 console 转发下来的业务报文，用于证明业务转发不依赖
  抓包端（抓包暂停 / 镜像队列满时，转发仍然连续到达）。
* HTTP：``/state``、``/send``、``/samples/<id>``，供 console 网页代理调用。
"""
from __future__ import annotations

import json
import os
import socket
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from dataclasses import dataclass
from typing import Any

from flask import Flask, jsonify, request

from .protocol import PacketFormatError, build_packet, parse_packet

MAX_SAMPLES = 200


@dataclass(frozen=True)
class AgentConfig:
    business_host: str = "console"
    business_port: int = 9100
    mirror_host: str = "console"
    mirror_port: int = 9101
    sink_host: str = "0.0.0.0"
    sink_port: int = 9300
    http_port: int = 8081


class SampleSender:
    def __init__(self, cfg: AgentConfig):
        self.cfg = cfg
        self._lock = threading.Lock()
        self._next_sample_id = 1
        self._next_business_id = 1
        self._samples: "deque[dict[str, Any]]" = deque(maxlen=MAX_SAMPLES)
        self.sent_total = 0
        self.skipped_total = 0
        self.send_errors = 0

    def send(self, *, round_token: int, source_port: int, count: int,
             payload_bytes: int = 64, gap_ms: float = 1.0,
             skip_every: int = 0,
             skip_ids: list[int] | None = None) -> dict[str, Any]:
        if not 0 <= int(round_token) <= 0xFFFFFFFF:
            raise ValueError("round_token 超出范围")
        if not 1024 <= int(source_port) <= 65535:
            raise ValueError("源端口必须在 1024..65535")
        if not 1 <= int(count) <= 500:
            raise ValueError("count 必须在 1..500")
        if not 0 <= int(payload_bytes) <= 1000:
            raise ValueError("payload_bytes 必须在 0..1000")
        if not 0 <= float(gap_ms) <= 1000:
            raise ValueError("gap_ms 必须在 0..1000")
        if not 0 <= int(skip_every) <= 500:
            raise ValueError("skip_every 必须在 0..500")
        payload = bytes((i * 37 + 11) & 0xFF for i in range(int(payload_bytes)))
        skip_set = set(int(v) for v in (skip_ids or []))

        with self._lock:
            sample_id = self._next_sample_id
            self._next_sample_id += 1
            first_id = self._next_business_id
            self._next_business_id += int(count)
        generated = list(range(first_id, first_id + int(count)))

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("0.0.0.0", int(source_port)))
        except OSError as exc:
            sock.close()
            raise ValueError(f"无法绑定源端口 {source_port}: {exc}") from exc

        sent: list[int] = []
        skipped: list[int] = []
        errors: list[int] = []
        try:
            for seq, bid in enumerate(generated):
                if bid in skip_set or (
                        int(skip_every) > 0 and (seq + 1) % int(skip_every) == 0):
                    skipped.append(bid)
                    continue
                packet = build_packet(bid, sample_id=sample_id, seq=seq,
                                      round_token=int(round_token),
                                      payload=payload)
                try:
                    sock.sendto(packet, (self.cfg.business_host,
                                         self.cfg.business_port))
                    sock.sendto(packet, (self.cfg.mirror_host,
                                         self.cfg.mirror_port))
                    sent.append(bid)
                except OSError:
                    errors.append(bid)
                if float(gap_ms):
                    time.sleep(float(gap_ms) / 1000.0)
        finally:
            sock.close()

        record = {
            "sample_id": sample_id,
            "round_token": int(round_token),
            "source_port": int(source_port),
            "count": int(count),
            "payload_bytes": int(payload_bytes),
            "gap_ms": float(gap_ms),
            "skip_every": int(skip_every),
            "created_at": time.time(),
            "generated_ids": generated,
            "sent_ids": sent,
            "skipped_ids": skipped,
            "send_error_ids": errors,
        }
        with self._lock:
            self._samples.append(record)
            self.sent_total += len(sent)
            self.skipped_total += len(skipped)
            self.send_errors += len(errors)
        return record

    def get(self, sample_id: int) -> dict[str, Any] | None:
        with self._lock:
            for rec in self._samples:
                if rec["sample_id"] == sample_id:
                    return dict(rec)
        return None

    def list(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in reversed(self._samples)]

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"samples": len(self._samples),
                    "sent_total": self.sent_total,
                    "skipped_total": self.skipped_total,
                    "send_errors": self.send_errors,
                    "next_business_id": self._next_business_id}


class Sink:
    """业务转发落地端：统计 console 转发下来的报文。"""

    def __init__(self, cfg: AgentConfig):
        self.cfg = cfg
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self.received = 0
        self.parse_errors = 0
        self.last_business_id: int | None = None
        self.last_at: float | None = None
        self._ids: "deque[int]" = deque(maxlen=200000)
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF,
                                  8 * 1024 * 1024)
        except OSError:
            pass
        self._sock.bind((cfg.sink_host, cfg.sink_port))
        self._sock.settimeout(0.2)
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="agent-sink",
                                        daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._sock.close()
        if self._thread:
            self._thread.join(timeout=1.0)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, _addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                pkt = parse_packet(data)
            except PacketFormatError:
                with self._lock:
                    self.parse_errors += 1
                continue
            with self._lock:
                self.received += 1
                self.last_business_id = pkt.business_id
                self.last_at = time.time()
                self._ids.append(pkt.business_id)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"received": self.received,
                    "parse_errors": self.parse_errors,
                    "last_business_id": self.last_business_id,
                    "last_at": self.last_at,
                    "distinct_ids": len(set(self._ids))}

    def ids(self) -> set[int]:
        with self._lock:
            return set(self._ids)


def http_post_json(url: str, payload: dict[str, Any],
                   timeout: float = 15.0) -> dict[str, Any]:
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_get_json(url: str, timeout: float = 5.0) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return {"error": str(exc)}


def create_agent(cfg: AgentConfig | None = None) -> Flask:
    cfg = cfg or AgentConfig(
        business_host=os.environ.get("CONSOLE_HOST", "console"),
        business_port=int(os.environ.get("BUSINESS_PORT", "9100")),
        mirror_host=os.environ.get("CONSOLE_HOST", "console"),
        mirror_port=int(os.environ.get("MIRROR_PORT", "9101")),
        sink_host="0.0.0.0",
        sink_port=int(os.environ.get("SINK_PORT", "9300")),
        http_port=int(os.environ.get("AGENT_PORT", "8081")),
    )
    app = Flask(__name__)
    sender = SampleSender(cfg)
    sink = Sink(cfg)
    sink.start()
    app.extensions["sender"] = sender
    app.extensions["sink"] = sink

    @app.get("/state")
    def state():
        return jsonify({"sender": sender.snapshot(),
                        "sink": sink.snapshot(),
                        "config": {"business_host": cfg.business_host,
                                   "business_port": cfg.business_port,
                                   "mirror_host": cfg.mirror_host,
                                   "mirror_port": cfg.mirror_port,
                                   "sink_port": cfg.sink_port}})

    @app.get("/samples")
    def samples():
        return jsonify({"samples": sender.list()})

    @app.get("/samples/<int:sample_id>")
    def sample(sample_id: int):
        rec = sender.get(sample_id)
        if rec is None:
            return jsonify({"error": "样例批次不存在"}), 404
        return jsonify(rec)

    @app.get("/sink")
    def sink_state():
        return jsonify(sink.snapshot())

    @app.post("/send")
    def send():
        body = request.get_json(silent=True) or {}
        try:
            rec = sender.send(
                round_token=int(body.get("round_token")),
                source_port=int(body.get("source_port")),
                count=int(body.get("count", 20)),
                payload_bytes=int(body.get("payload_bytes", 64)),
                gap_ms=float(body.get("gap_ms", 1.0)),
                skip_every=int(body.get("skip_every", 0)),
                skip_ids=[int(v) for v in (body.get("skip_ids") or [])],
            )
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify(rec)

    return app


def main() -> None:
    app = create_agent()
    port = int(os.environ.get("AGENT_PORT", "8081"))
    app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
