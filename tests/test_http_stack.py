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
    def __init__(self, capacity: int, capture_delay_ms: float = 0.0,
                 compress_timeout_ms: float | None = None,
                 compress_delay_ms: float = 0.0):
        self.business_port = free_udp_port()
        self.mirror_port = free_udp_port()
        self.sink_port = free_udp_port()
        self.web_port = free_tcp_port()
        self.agent_port = free_tcp_port()
        self.capacity = capacity
        self.capture_delay_ms = capture_delay_ms
        self.compress_timeout_ms = compress_timeout_ms
        self.compress_delay_ms = compress_delay_ms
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
            "COMPRESS_DELAY_MS": str(self.compress_delay_ms),
            "AGENT_HTTP": f"http://127.0.0.1:{self.agent_port}",
            "WEB_PORT": str(self.web_port),
        })
        if self.compress_timeout_ms is not None:
            console_env["COMPRESS_TIMEOUT_MS"] = str(self.compress_timeout_ms)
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

    def compression(self, enabled: bool) -> dict:
        return http_json(f"{self.base}/api/compression",
                         {"enabled": enabled})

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

    def test_compression_toggle_and_format_stats_over_http(self):
        with Stack(capacity=64, compress_timeout_ms=500.0) as st:
            port = 41013
            st.start_round(port)
            # 默认关闭：开关 API 回显、状态快照里压缩统计为 0。
            off = st.compression(True)
            self.assertTrue(off["enabled"])
            self.assertEqual(off["compression"]["compressed_packets"], 0)
            # 全 0 高压缩率载荷：应全部走压缩包。
            rec = st.send(count=20, payload_bytes=300,
                          payload_pattern="zero", gap_ms=1.0)
            n = len(rec["sent_ids"])

            def sink_compressed():
                state = st.state() or {}
                sink = (state.get("agent") or {}).get("sink") or {}
                return sink.get("compressed_packets", 0)

            self.assertTrue(wait_for(lambda: sink_compressed() >= n,
                                     timeout=15))
            state = st.state()
            comp = state["console"]["compression"]
            sink = state["agent"]["sink"]
            self.assertEqual(comp["compressed_packets"], n)
            self.assertEqual(comp["original_packets"], 0)
            self.assertEqual(sink["compressed_packets"], n)
            self.assertEqual(sink["original_packets"], 0)
            self.assertEqual(sink["restore_errors"], 0)
            # 出口与落地分格式字节数一致，且压缩确实省字节。
            self.assertEqual(comp["compressed_udp_bytes"],
                             sink["compressed_udp_bytes"])
            self.assertLess(sink["compressed_udp_bytes"],
                            330 * n)
            # 落地端每个编号恰好收到一份。
            self.assertEqual(sink["received"], n)

            # 关掉压缩后新发的包全部按原格式。
            st.compression(False)
            rec2 = st.send(count=10, payload_bytes=300,
                           payload_pattern="zero", gap_ms=1.0)
            n2 = len(rec2["sent_ids"])

            def sink_original_delta():
                state = st.state() or {}
                sink = (state.get("agent") or {}).get("sink") or {}
                return sink.get("original_packets", 0)

            self.assertTrue(wait_for(lambda: sink_original_delta() >= n2,
                                     timeout=15))
            state = st.state()
            comp = state["console"]["compression"]
            sink = state["agent"]["sink"]
            self.assertEqual(comp["original_packets"], n2)
            # 压缩包计数不增长：关闭后没有新压缩包。
            self.assertEqual(comp["compressed_packets"], n)
            self.assertEqual(sink["original_packets"], n2)

    def test_incompressible_payload_falls_back_to_original_over_http(self):
        with Stack(capacity=64, compress_timeout_ms=500.0) as st:
            port = 41014
            st.start_round(port)
            st.compression(True)
            rec = st.send(count=15, payload_bytes=300,
                          payload_pattern="seq", gap_ms=1.0)
            n = len(rec["sent_ids"])

            def original_count():
                state = st.state() or {}
                sink = (state.get("agent") or {}).get("sink") or {}
                return sink.get("original_packets", 0)

            self.assertTrue(wait_for(lambda: original_count() >= n,
                                     timeout=15))
            state = st.state()
            comp = state["console"]["compression"]
            sink = state["agent"]["sink"]
            self.assertEqual(sink["compressed_packets"], 0)
            self.assertEqual(sink["original_packets"], n)
            self.assertEqual(comp["compressed_packets"], 0)
            self.assertEqual(comp["not_shorter_count"], n)
            self.assertEqual(sink["restore_errors"], 0)

    def test_late_compression_result_sends_original_once_over_http(self):
        # 压缩任务注入 60ms 延迟，超过 20ms 预算：全部超时发原包，
        # 迟到结果只计数、不重发。走的是 compose 同款 COMPRESS_DELAY_MS。
        with Stack(capacity=64, compress_timeout_ms=20.0,
                   compress_delay_ms=60.0) as st:
            port = 41015
            st.start_round(port)
            st.compression(True)
            rec = st.send(count=8, payload_bytes=300,
                          payload_pattern="zero", gap_ms=3.0)
            n = len(rec["sent_ids"])

            def sink_received():
                state = st.state() or {}
                return ((state.get("agent") or {}).get("sink") or {}) \
                    .get("received", 0)

            self.assertTrue(wait_for(lambda: sink_received() >= n,
                                     timeout=20))

            def late_voided():
                state = st.state() or {}
                comp = (state.get("console") or {}).get("compression") or {}
                return comp.get("late_results", 0)

            self.assertTrue(wait_for(lambda: late_voided() >= n, timeout=20))
            state = st.state()
            comp = state["console"]["compression"]
            sink = state["agent"]["sink"]
            self.assertEqual(comp["timeout_count"], n)
            self.assertEqual(comp["late_results"], n)
            self.assertEqual(comp["compressed_packets"], 0)
            self.assertEqual(comp["original_packets"], n)
            self.assertEqual(sink["compressed_packets"], 0)
            self.assertEqual(sink["original_packets"], n)
            # 每个报文恰好一份，迟到结果没有造成重复发送。
            self.assertEqual(sink["received"], n)
            self.assertEqual(sink["restore_errors"], 0)

    def test_compression_endpoint_validates_boolean(self):
        with Stack(capacity=64) as st:
            req = urllib.request.Request(
                f"{st.base}/api/compression",
                data=json.dumps({"enabled": "yes"}).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            try:
                urllib.request.urlopen(req, timeout=10)
                self.fail("应返回 400")
            except urllib.error.HTTPError as exc:
                self.assertEqual(exc.code, 400)


if __name__ == "__main__":
    unittest.main()
