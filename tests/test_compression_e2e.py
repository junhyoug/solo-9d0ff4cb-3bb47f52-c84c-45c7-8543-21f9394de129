"""端到端测试：真实 UDP 上的出口逐包压缩与落地还原。

复用抓包台的进程内 harness（业务/镜像/落地都是真实 UDP socket），验证：

* 开关关闭：全部原包，落地统计与出口一致；
* 开启压缩 + 高压缩率载荷：出口发出压缩包，落地端解压还原，逐字节等于
  发送端原报文，且压缩封装确实更短；
* 不可压缩载荷：试压缩但没变短，全部发原包；
* 压缩结果迟到（注入压缩延迟 > 20ms 预算）：20ms 内发原包，迟到结果作废
  不重发，落地端每个报文只收到一份；
* 压缩包与原包交错到达，落地端逐包独立还原、分别登记两种格式的包数字节。
"""
from __future__ import annotations

import time
import unittest

from app.agent import Sink
from app.business import BusinessEndpoint, EndpointConfig
from app.protocol import KIND_DATA, build_packet, peek_kind

from test_e2e_udp import ConsoleHarness  # noqa: E402


class CompressionHarness(ConsoleHarness):
    """带压缩延迟注入开关的 console harness。"""

    def __init__(self, compression_delay_ms: float = 0.0,
                 timeout_ms: float = 20.0, workers: int = 4):
        super().__init__()
        # 父类已按默认配置建好端点；这里用带注入的 EndpointConfig 重建
        # 业务端点，镜像/hub/sink 保持不变。
        self.business.stop()
        cfg = EndpointConfig(
            business_host="127.0.0.1",
            business_port=self.business_port,
            mirror_host="127.0.0.1",
            mirror_port=self.mirror_port,
            forward_host="127.0.0.1",
            forward_port=self.sink_port,
            compression_timeout_ms=timeout_ms,
            compression_workers=workers,
            compression_delay_ms=compression_delay_ms,
        )
        self.business = BusinessEndpoint(self.hub, cfg)

    def __enter__(self):
        self.sink.start()
        self.hub.start_worker()
        self.business.start()
        self.mirror.start()
        return self


def wait_sink_total(sink: Sink, n: int, timeout: float = 8.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if sink.snapshot()["received"] >= n:
            return True
        time.sleep(0.01)
    return sink.snapshot()["received"] >= n


class CompressionE2ETests(unittest.TestCase):
    def test_disabled_sends_all_original(self):
        with CompressionHarness() as h:
            rnd = h.hub.start_round(42000)
            rec = h.sender.send(round_token=rnd.token, source_port=42000,
                                count=20, payload_bytes=200,
                                payload_pattern="zero", gap_ms=1.0)
            self.assertTrue(wait_sink_total(h.sink, len(rec["sent_ids"])))
            snap = h.business.pipeline.snapshot()
            sink = h.sink.snapshot()
            self.assertEqual(snap["compressed_packets"], 0)
            self.assertEqual(snap["original_packets"], len(rec["sent_ids"]))
            self.assertEqual(sink["compressed_packets"], 0)
            self.assertEqual(sink["original_packets"], len(rec["sent_ids"]))
            self.assertEqual(sink["restore_errors"], 0)

    def test_compressed_path_restores_byte_identical_datagrams(self):
        # e2e 关注真实 UDP 上的封装/还原/统计守恒；20ms 硬预算的精确时序
        # 由 test_compression.py 用屏障严格断言。共享 CI 环境调度抖动不可控，
        # 这里给宽裕预算，保证可压缩包稳定走压缩路径而不被偶发抢占误超时。
        with CompressionHarness(timeout_ms=500.0) as h:
            rnd = h.hub.start_round(42001)
            h.business.pipeline.set_enabled(True)
            rec = h.sender.send(round_token=rnd.token, source_port=42001,
                                count=30, payload_bytes=300,
                                payload_pattern="zero", gap_ms=1.0)
            sent_ids = rec["sent_ids"]
            self.assertTrue(wait_sink_total(h.sink, len(sent_ids)))
            # 等调度线程把所有结果处理完。
            self.assertTrue(h.hub.wait_until(
                lambda: h.business.pipeline.snapshot()["pending"] == 0,
                timeout=3.0))
            pipe_snap = h.business.pipeline.snapshot()
            sink = h.sink.snapshot()

            # 全 0 载荷必然压短：出口与落地都应是 30 个压缩包、0 原包。
            self.assertEqual(pipe_snap["compressed_packets"], len(sent_ids))
            self.assertEqual(pipe_snap["original_packets"], 0)
            self.assertEqual(sink["compressed_packets"], len(sent_ids))
            self.assertEqual(sink["original_packets"], 0)
            self.assertEqual(sink["restore_errors"], 0)
            # 出口与落地的分格式字节数一致。
            self.assertEqual(pipe_snap["compressed_udp_bytes"],
                             sink["compressed_udp_bytes"])
            # 压缩确实省了字节。
            original_total = len(build_packet(
                0, sample_id=1, seq=0, round_token=rnd.token,
                payload=b"\x00" * 300)) * len(sent_ids)
            self.assertLess(sink["compressed_udp_bytes"], original_total)

            # 逐字节无损核对：落地端还原出的仍是合法 kind=1 报文，头部字段
            # 与载荷和发送清单完全一致（send_ns 为发送端时刻戳，随包保留）。
            from app.protocol import parse_packet
            for bid in sent_ids:
                restored = h.sink.restored(bid)
                self.assertIsNotNone(restored, f"编号 {bid} 未登记还原结果")
                self.assertEqual(peek_kind(restored), KIND_DATA)
                pkt = parse_packet(restored)
                self.assertEqual(pkt.business_id, bid)
                self.assertEqual(pkt.sample_id, rec["sample_id"])
                self.assertEqual(pkt.seq,
                                 rec["generated_ids"].index(bid))
                self.assertEqual(pkt.round_token, rnd.token)
                self.assertEqual(pkt.payload, b"\x00" * 300)
            # 每个编号恰好一份，无重复。
            self.assertEqual(set(sent_ids), h.sink.ids())

    def test_incompressible_payload_always_original(self):
        with CompressionHarness(timeout_ms=500.0) as h:
            rnd = h.hub.start_round(42002)
            h.business.pipeline.set_enabled(True)
            rec = h.sender.send(round_token=rnd.token, source_port=42002,
                                count=20, payload_bytes=300,
                                payload_pattern="seq", gap_ms=1.0)
            self.assertTrue(wait_sink_total(h.sink, len(rec["sent_ids"])))
            self.assertTrue(h.hub.wait_until(
                lambda: h.business.pipeline.snapshot()["pending"] == 0,
                timeout=3.0))
            pipe_snap = h.business.pipeline.snapshot()
            sink = h.sink.snapshot()
            self.assertEqual(pipe_snap["not_shorter_count"],
                             len(rec["sent_ids"]))
            self.assertEqual(pipe_snap["compressed_packets"], 0)
            self.assertEqual(sink["compressed_packets"], 0)
            self.assertEqual(sink["original_packets"], len(rec["sent_ids"]))
            self.assertEqual(pipe_snap["original_udp_bytes"],
                             sink["original_udp_bytes"])

    def test_late_compression_result_sends_original_once(self):
        # 每个压缩任务睡 60ms，远超 20ms 预算：全部走超时原包路径。
        with CompressionHarness(compression_delay_ms=60.0, timeout_ms=20.0,
                                workers=4) as h:
            rnd = h.hub.start_round(42003)
            h.business.pipeline.set_enabled(True)
            rec = h.sender.send(round_token=rnd.token, source_port=42003,
                                count=12, payload_bytes=300,
                                payload_pattern="zero", gap_ms=2.0)
            sent_ids = rec["sent_ids"]
            self.assertTrue(wait_sink_total(h.sink, len(sent_ids),
                                            timeout=15.0))
            # 等到迟到结果全部回到管线并被作废。
            self.assertTrue(h.hub.wait_until(
                lambda: h.business.pipeline.snapshot()["late_results"]
                == len(sent_ids), timeout=10.0),
                "迟到结果未全部作废")
            pipe_snap = h.business.pipeline.snapshot()
            sink = h.sink.snapshot()

            self.assertEqual(pipe_snap["timeout_count"], len(sent_ids))
            self.assertEqual(pipe_snap["late_results"], len(sent_ids))
            self.assertEqual(pipe_snap["compressed_packets"], 0)
            self.assertEqual(pipe_snap["original_packets"], len(sent_ids))
            # 落地端：零压缩包、每个编号恰好一份原包，无重复发送。
            self.assertEqual(sink["compressed_packets"], 0)
            self.assertEqual(sink["original_packets"], len(sent_ids))
            self.assertEqual(sink["received"], len(sent_ids))
            self.assertEqual(h.sink.ids(), set(sent_ids))
            self.assertEqual(sink["restore_errors"], 0)
            # 原包内容仍可逐字节核对。
            for bid in sent_ids:
                restored = h.sink.restored(bid)
                self.assertIsNotNone(restored)
                self.assertEqual(peek_kind(restored), KIND_DATA)

    def test_interleaved_formats_are_independently_restored(self):
        # 同一批里交替可压缩/不可压缩载荷：出口混合两种格式，落地端逐包
        # 独立还原，互不影响。宽裕预算排除调度抖动，只验证格式分流与还原。
        with CompressionHarness(timeout_ms=500.0) as h:
            rnd = h.hub.start_round(42004)
            h.business.pipeline.set_enabled(True)
            sock = h.sender
            import socket as _socket
            udp = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
            udp.bind(("0.0.0.0", 42004))
            try:
                n = 20
                for seq in range(n):
                    compressible = seq % 2 == 0
                    payload = (b"\x00" * 250 if compressible
                               else bytes((i * 37 + 11) & 0xFF
                                          for i in range(250)))
                    pkt = build_packet(1000 + seq, sample_id=99, seq=seq,
                                       round_token=rnd.token, payload=payload)
                    udp.sendto(pkt, ("127.0.0.1", h.business_port))
                    time.sleep(0.002)
            finally:
                udp.close()
            self.assertTrue(wait_sink_total(h.sink, n))
            self.assertTrue(h.hub.wait_until(
                lambda: h.business.pipeline.snapshot()["pending"] == 0,
                timeout=3.0))
            sink = h.sink.snapshot()
            pipe_snap = h.business.pipeline.snapshot()
            self.assertEqual(sink["compressed_packets"], n // 2)
            self.assertEqual(sink["original_packets"], n // 2)
            self.assertEqual(sink["received"], n)
            self.assertEqual(sink["restore_errors"], 0)
            # 出口与落地口径一致。
            self.assertEqual(pipe_snap["compressed_packets"],
                             sink["compressed_packets"])
            self.assertEqual(pipe_snap["original_packets"],
                             sink["original_packets"])
            for seq in range(n):
                bid = 1000 + seq
                restored = h.sink.restored(bid)
                self.assertIsNotNone(restored)
                # 无论走压缩还是原文，落地登记的都是还原后的 kind=1 字节。
                self.assertEqual(peek_kind(restored), KIND_DATA)
                from app.protocol import parse_packet
                pkt = parse_packet(restored)
                self.assertEqual(pkt.business_id, bid)
                self.assertEqual(pkt.sample_id, 99)
                self.assertEqual(pkt.seq, seq)
                expected_payload = (
                    b"\x00" * 250 if seq % 2 == 0
                    else bytes((i * 37 + 11) & 0xFF for i in range(250)))
                self.assertEqual(pkt.payload, expected_payload)


if __name__ == "__main__":
    unittest.main()
