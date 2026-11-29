"""全栈测试：console 与 agent 各起一个进程，真实 UDP + HTTP，模拟 compose。

本机没有 Docker 时也能跑；compose 里的两个服务就是这两个入口：
  console: python -m app.web
  agent:   python -m app.agent
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYTHON = sys.executable


def free_udp_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def free_tcp_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http_json(url: str, payload: dict | None = None,
              timeout: float = 10.0) -> dict:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers,
                                 method="POST" if data else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def wait_for(fn, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return last
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(interval)
    return last


class Stack:
    def __init__(self, capacity: int, capture_delay_ms: float = 0.0):
        self.business_port = free_udp_port()
        self.mirror_port = free_udp_port()
        self.sink_port = free_udp_port()
        self.web_port = free_tcp_port()
        self.agent_port = free_tcp_port()
        self.capacity = capacity
        self.capture_delay_ms = capture_delay_ms
        self.procs: list[subprocess.Popen] = []

    def __enter__(self):
        env = dict(os.environ)
        inherited = env.get("PYTHONPATH", "")
        env.update({
            "PYTHONPATH": os.pathsep.join(
                p for p in (ROOT, inherited) if p),
            "PYTHONDONTWRITEBYTECODE": "1",
        })
        agent_env = dict(env)
        agent_env.update({
            "CONSOLE_HOST": "127.0.0.1",
            "BUSINESS_PORT": str(self.business_port),
            "MIRROR_PORT": str(self.mirror_port),
            "SINK_PORT": str(self.sink_port),
            "AGENT_PORT": str(self.agent_port),
        })
        console_env = dict(env)
        console_env.update({
            "BUSINESS_PORT": str(self.business_port),
            "MIRROR_PORT": str(self.mirror_port),
            "FORWARD_HOST": "127.0.0.1",
            "FORWARD_PORT": str(self.sink_port),
            "MIRROR_QUEUE_CAPACITY": str(self.capacity),
            "CAPTURE_DELAY_MS": str(self.capture_delay_ms),
            "AGENT_HTTP": f"http://127.0.0.1:{self.agent_port}",
            "WEB_PORT": str(self.web_port),
        })
        self.agent = subprocess.Popen(
            [PYTHON, "-m", "app.agent"], cwd=ROOT, env=agent_env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.console = subprocess.Popen(
            [PYTHON, "-m", "app.web"], cwd=ROOT, env=console_env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.procs = [self.agent, self.console]
        self.base = f"http://127.0.0.1:{self.web_port}"
        assert wait_for(lambda: self.state(), timeout=15), "console 未就绪"
        return self

    def __exit__(self, *exc):
        for proc in self.procs:
            proc.terminate()
        for proc in self.procs:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()

    def state(self) -> dict | None:
        try:
            return http_json(f"{self.base}/api/state")
        except (urllib.error.URLError, OSError):
            return None

    def start_round(self, port: int) -> dict:
        return http_json(f"{self.base}/api/round/start",
                         {"source_port": port})

    def pause(self, paused: bool) -> dict:
        return http_json(f"{self.base}/api/pause", {"paused": paused})

    def send(self, **kwargs) -> dict:
        return http_json(f"{self.base}/api/samples", kwargs, timeout=60)

    def lookup(self, ids: list[int]) -> dict:
        return http_json(f"{self.base}/api/lookup?ids=" +
                         ",".join(str(i) for i in ids), timeout=30)

    def round_detail(self, round_id: int) -> dict:
        return http_json(f"{self.base}/api/rounds/{round_id}")

    def business_received(self) -> int:
        st = self.state() or {}
        return (st.get("console") or {}).get("business", {}) \
            .get("received", 0)

    def sink_received(self) -> int:
        st = self.state() or {}
        return (st.get("agent") or {}).get("sink", {}).get("received", 0)


class HttpStackTests(unittest.TestCase):
    def test_queue_full_via_http_over_real_udp(self):
        with Stack(capacity=3) as st:
            port = 41010
            rnd = st.start_round(port)
            st.pause(True)  # 抓包端不读，队列满
            rec = st.send(count=25, payload_bytes=16, gap_ms=1.0)
            self.assertEqual(len(rec["sent_ids"]), 25)
            self.assertTrue(wait_for(lambda: st.business_received() >= 25),
                            "业务侧没有收全，业务路径可能被抓包侧阻塞")
            self.assertTrue(wait_for(lambda: st.sink_received() >= 25),
                            "业务转发没有到达落地端")
            self.assertEqual(st.state()["queue_depth"], 3)
            st.start_round(port)
            detail = st.round_detail(rnd["round_id"])
            self.assertEqual(detail["business_received"], 25)
            self.assertEqual(detail["missed_total"], 25 - detail["caught"])
            self.assertEqual(detail["missed_by_reason"]["queue_full"],
                             25 - detail["caught"] - detail["leftover"])
            self.assertGreater(detail["missed_total"], 0)
            lookup = st.lookup(rec["generated_ids"])
            missed = [i for i in lookup["items"]
                      if i["receipt"] and not any(r["caught"]
                                                  for r in i["rounds"])]
            self.assertEqual(len(missed), detail["missed_total"])
            for item in missed:
                # 暂停期间队列打满：要么入队时被拒（queue_full），
                # 要么封存时还堆在队列里（leftover_in_queue）。
                self.assertIn(item["rounds"][0]["reason"],
                              ("queue_full", "leftover_in_queue"))

    def test_round_switch_and_old_inflight_do_not_touch_new_round(self):
        with Stack(capacity=64, capture_delay_ms=20) as st:
            port = 41011
            rnd1 = st.start_round(port)
            rec1 = st.send(count=12, gap_ms=0.0)
            self.assertTrue(wait_for(lambda: st.business_received() >= 12))
            rnd2 = st.start_round(port)  # 立刻换轮
            first = st.round_detail(rnd1["round_id"])
            time.sleep(0.3)
            second = st.round_detail(rnd1["round_id"])
            self.assertEqual(first, second, "封存结果被在途旧副本改动")
            self.assertEqual(second["caught"] + second["missed_total"],
                             second["business_received"])
            # 新一轮接收并抓到自己批次的报文
            rec2 = st.send(count=10, gap_ms=1.0)
            self.assertTrue(wait_for(
                lambda: st.round_detail(rnd2["round_id"])["caught"] >= 10))
            d2 = st.round_detail(rnd2["round_id"])
            self.assertEqual(d2["business_received"], 10)
            self.assertEqual(d2["missed_total"], 0)
            lookup = st.lookup(rec2["generated_ids"])
            for item in lookup["items"]:
                self.assertIsNotNone(item["receipt"])
                self.assertEqual(item["receipt"]["round_id"],
                                 rnd2["round_id"])
                self.assertTrue(item["rounds"][0]["caught"])

    def test_pause_resume_and_telemetry_loss_over_http(self):
        with Stack(capacity=64) as st:
            port = 41012
            rnd = st.start_round(port)
            st.pause(True)
            rec = st.send(count=8, gap_ms=1.0, skip_every=4)
            self.assertTrue(wait_for(lambda: st.business_received()
                                     >= len(rec["sent_ids"])))
            time.sleep(0.2)
            self.assertEqual(st.round_detail(rnd["round_id"])["caught"], 0)
            st.pause(False)
            self.assertTrue(wait_for(
                lambda: st.round_detail(rnd["round_id"])["caught"]
                >= len(rec["sent_ids"])))
            lookup = st.lookup(rec["generated_ids"])
            by_id = {i["business_id"]: i for i in lookup["items"]}
            for bid in rec["skipped_ids"]:
                self.assertIsNone(by_id[bid]["receipt"])
            for bid in rec["sent_ids"]:
                self.assertTrue(by_id[bid]["rounds"][0]["caught"])


if __name__ == "__main__":
    unittest.main()
