"""端到端测试：真实 UDP 业务/镜像通道 + 内置收发端。

测试在同一进程里跑 console 的两个 UDP 端点、抓包 worker，以及 agent 的
SampleSender / Sink，报文走 loopback 上的真实 UDP socket。
"""
from __future__ import annotations

import socket
import threading
import time
import unittest

from app.agent import AgentConfig, SampleSender, Sink
from app.business import BusinessEndpoint, EndpointConfig, MirrorEndpoint
from app.collector import CaptureHub


def free_udp_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class ConsoleHarness:
    def __init__(self, capacity: int = 8, capture_delay_ms: float = 0.0):
        self.hub = CaptureHub(capacity=capacity,
                              capture_delay_ms=capture_delay_ms,
                              batch_size=16)
        self.business_port = free_udp_port()
        self.mirror_port = free_udp_port()
        self.sink_port = free_udp_port()
        cfg = EndpointConfig(
            business_host="127.0.0.1",
            business_port=self.business_port,
            mirror_host="127.0.0.1",
            mirror_port=self.mirror_port,
            forward_host="127.0.0.1",
            forward_port=self.sink_port,
        )
        self.business = BusinessEndpoint(self.hub, cfg)
        self.mirror = MirrorEndpoint(self.hub, cfg)
        self.agent_cfg = AgentConfig(
            business_host="127.0.0.1",
            business_port=self.business_port,
            mirror_host="127.0.0.1",
            mirror_port=self.mirror_port,
            sink_host="127.0.0.1",
            sink_port=self.sink_port,
        )
        self.sender = SampleSender(self.agent_cfg)
        self.sink = Sink(self.agent_cfg)

    def __enter__(self):
        self.sink.start()
        self.hub.start_worker()
        self.business.start()
        self.mirror.start()
        return self

    def __exit__(self, *exc):
        self.business.stop()
        self.mirror.stop()
        self.hub.stop_worker()
        self.sink.stop()

    def wait_receipts(self, n: int, timeout: float = 5.0) -> bool:
        return self.hub.wait_until(
            lambda: self.business.stats.snapshot()["received"] >= n,
            timeout=timeout)

    def wait_caught(self, round_id: int, n: int, timeout: float = 5.0) -> bool:
        return self.hub.wait_until(
            lambda: len(self.hub.caught_ids(round_id)) >= n, timeout=timeout)


class RealUdpFlowTests(unittest.TestCase):
    def test_sample_round_trip_matches_by_business_id(self):
        with ConsoleHarness(capacity=64) as h:
            rnd = h.hub.start_round(41000)
            rec = h.sender.send(round_token=rnd.token, source_port=41000,
                                count=30, payload_bytes=32, gap_ms=1.0)
            self.assertTrue(h.wait_receipts(30), "业务侧未收到全部样例")
            self.assertTrue(h.wait_caught(rnd.id, 30), "抓包侧未记下全部样例")
            h.hub.start_round(41000)  # 封存
            detail = h.hub.round_detail(rnd.id)
            self.assertEqual(detail["business_received"], 30)
            self.assertEqual(detail["caught"], 30)
            self.assertEqual(detail["missed_total"], 0)
            self.assertEqual(h.hub.snapshot()["late_copy_drops"], 0)
            lookup = h.hub.lookup_many(rec["generated_ids"])
            self.assertEqual(len(lookup), 30)
            for bid in rec["generated_ids"]:
                entry = lookup[bid]
                self.assertIsNotNone(entry["receipt"])
                self.assertTrue(entry["rounds"][0]["caught"])
            sink_ids = h.sink.ids()
            self.assertTrue(set(rec["sent_ids"]).issubset(sink_ids),
                            "业务转发未全部落到 sink")

    def test_queue_full_only_drops_copies_and_counts_missed(self):
        with ConsoleHarness(capacity=4) as h:
            rnd = h.hub.start_round(41001)
            h.hub.set_paused(True)  # 抓包端不读，队列必然打满
            rec = h.sender.send(round_token=rnd.token, source_port=41001,
                                count=20, payload_bytes=16, gap_ms=1.0)
            self.assertTrue(h.wait_receipts(20), "队列满不应阻塞业务接收")
            self.assertEqual(len(rec["sent_ids"]), 20)
            self.assertEqual(h.hub.queue_depth(), 4)
            # 业务转发仍然全部到达 sink，说明业务路径没有被抓包端拖住。
            self.assertTrue(h.hub.wait_until(
                lambda: set(rec["sent_ids"]).issubset(h.sink.ids()),
                timeout=5.0), "业务转发被抓包端阻塞")
            h.hub.start_round(41001)
            detail = h.hub.round_detail(rnd.id)
            self.assertEqual(detail["business_received"], 20)
            self.assertLessEqual(detail["caught"], 4)
            self.assertEqual(detail["dropped_full"], 20 - detail["caught"]
                             - detail["leftover"])
            self.assertEqual(detail["missed_total"], 20 - detail["caught"])
            self.assertEqual(
                detail["missed_by_reason"]["queue_full"] +
                detail["missed_by_reason"]["leftover_in_queue"] +
                detail["missed_by_reason"]["sealed_not_recorded"],
                detail["missed_total"])

    def test_pause_stops_reading_but_not_business(self):
        with ConsoleHarness(capacity=64) as h:
            rnd = h.hub.start_round(41002)
            h.hub.set_paused(True)
            rec = h.sender.send(round_token=rnd.token, source_port=41002,
                                count=10, gap_ms=1.0)
            self.assertTrue(h.wait_receipts(10))
            time.sleep(0.1)
            self.assertEqual(h.hub.caught_ids(rnd.id), set())
            h.hub.set_paused(False)
            self.assertTrue(h.wait_caught(rnd.id, 10), "恢复后没有继续读包")
            h.hub.start_round(41002)
            detail = h.hub.round_detail(rnd.id)
            self.assertEqual(detail["missed_total"], 0)
            self.assertTrue(set(rec["sent_ids"]).issubset(h.sink.ids()))

    def test_telemetry_loss_vs_capture_miss_are_distinguishable(self):
        with ConsoleHarness(capacity=64) as h:
            rnd = h.hub.start_round(41003)
            rec = h.sender.send(round_token=rnd.token, source_port=41003,
                                count=10, gap_ms=1.0, skip_every=5)
            lost = rec["skipped_ids"]
            self.assertEqual(len(lost), 2)
            sent = rec["sent_ids"]
            self.assertTrue(h.wait_receipts(len(sent)))
            self.assertTrue(h.wait_caught(rnd.id, len(sent)))
            h.hub.start_round(41003)
            lookup = h.hub.lookup_many(rec["generated_ids"])
            for bid in lost:
                self.assertIsNone(lookup[bid]["receipt"],
                                  "模拟上游未发的报文不应出现在业务收包")
            for bid in sent:
                self.assertIsNotNone(lookup[bid]["receipt"])
                self.assertTrue(lookup[bid]["rounds"][0]["caught"])

    def test_new_round_seals_and_old_copies_do_not_enter_new_queue(self):
        with ConsoleHarness(capacity=64, capture_delay_ms=30) as h:
            rnd = h.hub.start_round(41004)
            rec = h.sender.send(round_token=rnd.token, source_port=41004,
                                count=8, gap_ms=0.0)
            self.assertTrue(h.wait_receipts(len(rec["sent_ids"])))
            # 立刻换轮：抓包端很可能还在处理旧轮副本。
            rnd2 = h.hub.start_round(41004)
            snapshot1 = h.hub.round_detail(rnd.id)
            time.sleep(0.2)
            snapshot2 = h.hub.round_detail(rnd.id)
            self.assertEqual(snapshot1, snapshot2,
                             "封存结果被在途旧副本改动")
            self.assertEqual(snapshot2["business_received"],
                             len(rec["sent_ids"]))
            self.assertEqual(
                snapshot2["caught"] + snapshot2["missed_total"],
                snapshot2["business_received"])
            self.assertEqual(h.hub.caught_ids(rnd2.id), set(),
                             "旧轮副本不应进入新轮")
            self.assertEqual(h.hub.queue_depth(), 0)

    def test_lookup_reports_business_receipt_and_each_round(self):
        with ConsoleHarness(capacity=64) as h:
            rnd1 = h.hub.start_round(41005)
            rec1 = h.sender.send(round_token=rnd1.token, source_port=41005,
                                 count=5, gap_ms=0.5)
            self.assertTrue(h.wait_caught(rnd1.id, 5))
            sel = rec1["generated_ids"][:3]
            h.hub.start_round(41006)
            detail = h.hub.lookup_many(sel)
            for bid in sel:
                self.assertIsNotNone(detail[bid]["receipt"])
                self.assertEqual(detail[bid]["receipt"]["round_id"], rnd1.id)
                self.assertTrue(detail[bid]["rounds"][0]["caught"])


if __name__ == "__main__":
    unittest.main()
