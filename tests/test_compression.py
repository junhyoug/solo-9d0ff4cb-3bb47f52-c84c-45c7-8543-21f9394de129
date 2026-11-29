"""压缩协议与出口压缩管线单元测试。

覆盖：
* kind=2 封装/还原的往返、CRC 与长度校验、损坏检测；
* 管线四种出口：正常压缩、没变短发原包、压缩失败发原包、20ms 超时发原包；
* 迟到压缩结果只统计、绝不重发（每个报文恰好一个 UDP 包）；
* 开关关闭/运行中切换：关掉后新报文直接原文转发；
* 业务线程不被压缩耗时阻塞。
"""
from __future__ import annotations

import threading
import time
import unittest

from app.compression import (OUT_COMPRESSED, OUT_ORIGINAL_DISABLED,
                             OUT_ORIGINAL_FAILED,
                             OUT_ORIGINAL_NOT_SHORTER,
                             OUT_ORIGINAL_TIMEOUT, CompressionPipeline)
from app.protocol import (HEADER_SIZE, KIND_COMPRESSED, KIND_DATA,
                          PacketFormatError, build_compressed, build_packet,
                          parse_compressed, parse_packet, peek_kind)


def soft_packet(bid: int = 1, n: int = 300) -> bytes:
    return build_packet(bid, sample_id=1, seq=bid - 1, round_token=42,
                        payload=b"\x00" * n)


def hard_packet(bid: int = 2, n: int = 300) -> bytes:
    return build_packet(bid, sample_id=1, seq=bid - 1, round_token=42,
                        payload=bytes((i * 37 + 11) & 0xFF for i in range(n)))


class ProtocolTests(unittest.TestCase):
    def test_compressed_roundtrip_is_byte_identical(self):
        original = soft_packet()
        envelope = build_compressed(original)
        self.assertEqual(peek_kind(envelope), KIND_COMPRESSED)
        self.assertEqual(peek_kind(original), KIND_DATA)
        pkt, restored = parse_compressed(envelope)
        self.assertEqual(restored, original)
        self.assertEqual(pkt.business_id, 1)
        # 还原结果仍可被普通 kind=1 解析器接受。
        self.assertEqual(parse_packet(restored).business_id, 1)

    def test_envelope_shorter_only_for_compressible_payload(self):
        soft = soft_packet(n=300)
        hard = hard_packet(n=300)
        self.assertLess(len(build_compressed(soft)), len(soft))
        # 近似随机载荷 + zlib 封装头，封装必然更长。
        self.assertGreater(len(build_compressed(hard)), len(hard))

    def test_crc_detects_corruption(self):
        envelope = bytearray(build_compressed(soft_packet()))
        envelope[-1] ^= 0xFF  # 翻转压缩数据最后一个字节
        with self.assertRaises(PacketFormatError):
            parse_compressed(bytes(envelope))

    def test_truncated_and_bad_method_rejected(self):
        envelope = build_compressed(soft_packet())
        with self.assertRaises(PacketFormatError):
            parse_compressed(envelope[:HEADER_SIZE + 5])
        bad = bytearray(envelope)
        # method 字段位于 30 + 2(orig_len) + 4(crc) + 4(comp_len)
        bad[30 + 2 + 4 + 4] = 99
        with self.assertRaises(PacketFormatError):
            parse_compressed(bytes(bad))

    def test_build_rejects_non_data_packet(self):
        envelope = build_compressed(soft_packet())
        with self.assertRaises(PacketFormatError):
            build_compressed(envelope)

    def test_declared_length_mismatch_rejected(self):
        envelope = bytearray(build_compressed(soft_packet()))
        envelope[30] = (envelope[30] + 1) & 0xFF  # 篡改 orig_len 高位字节
        with self.assertRaises(PacketFormatError):
            parse_compressed(bytes(envelope))


class PipelineTests(unittest.TestCase):
    def _wait_until(self, pipe: CompressionPipeline, total: int,
                    timeout: float = 2.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            snap = pipe.snapshot()
            if snap["compressed_packets"] + snap["original_packets"] >= total:
                return
            time.sleep(0.005)
        self.fail(f"管线未在 {timeout}s 内处理完，snapshot={pipe.snapshot()}")

    def test_disabled_forwards_original_immediately(self):
        sent: list[bytes] = []
        pipe = CompressionPipeline(sent.append, timeout_ms=20, enabled=False)
        try:
            original = soft_packet()
            t0 = time.perf_counter()
            outcome = pipe.forward(original)
            waited_ms = (time.perf_counter() - t0) * 1000
            self.assertEqual(outcome, OUT_ORIGINAL_DISABLED)
            self.assertEqual(sent, [original])
            self.assertLess(waited_ms, 5)
        finally:
            pipe.close()

    def test_compressible_packet_sent_compressed(self):
        sent: list[bytes] = []
        pipe = CompressionPipeline(sent.append, timeout_ms=20)
        try:
            pipe.set_enabled(True)
            original = soft_packet()
            pipe.forward(original)
            self._wait_until(pipe, 1)
            snap = pipe.snapshot()
            self.assertEqual(snap["compressed_packets"], 1)
            self.assertEqual(snap["original_packets"], 0)
            self.assertEqual(len(sent), 1)
            self.assertEqual(peek_kind(sent[0]), KIND_COMPRESSED)
            self.assertLess(snap["compressed_udp_bytes"], len(original))
            _, restored = parse_compressed(sent[0])
            self.assertEqual(restored, original)
            self.assertLess(snap["max_wait_us"] / 1000.0, 20.0)
        finally:
            pipe.close()

    def test_not_shorter_sends_original_and_counts_reason(self):
        sent: list[bytes] = []
        pipe = CompressionPipeline(sent.append, timeout_ms=20)
        try:
            pipe.set_enabled(True)
            original = hard_packet()
            pipe.forward(original)
            self._wait_until(pipe, 1)
            snap = pipe.snapshot()
            self.assertEqual(snap["not_shorter_count"], 1)
            self.assertEqual(snap["compressed_packets"], 0)
            self.assertEqual(sent, [original])
            self.assertEqual(snap["original_udp_bytes"], len(original))
        finally:
            pipe.close()

    def test_compression_failure_sends_original(self):
        def boom(_data: bytes) -> bytes:
            raise RuntimeError("compressor exploded")

        sent: list[bytes] = []
        # 给足预算：本用例只验证「压缩异常 -> 发原包」，超时路径另有专测；
        # 避免高负载下异常任务排队过久被 20ms 预算误判成超时。
        pipe = CompressionPipeline(sent.append, timeout_ms=500,
                                   compressor=boom, workers=2)
        try:
            pipe.set_enabled(True)
            original = soft_packet()
            pipe.forward(original)
            deadline = time.time() + 2.0
            while time.time() < deadline:
                snap = pipe.snapshot()
                if snap["failed_count"] == 1:
                    break
                time.sleep(0.005)
            snap = pipe.snapshot()
            self.assertEqual(snap["failed_count"], 1)
            self.assertEqual(snap["timeout_count"], 0)
            self.assertEqual(snap["compressed_packets"], 0)
            self.assertEqual(sent, [original])
        finally:
            pipe.close()

    def test_timeout_sends_original_and_late_result_is_voided(self):
        barrier = threading.Event()

        def slow(data: bytes) -> bytes:
            # 阻塞到测试放行，确保 20ms 预算到期时结果一定还没好。
            barrier.wait(timeout=2.0)
            return build_compressed(data)

        sent: list[bytes] = []
        pipe = CompressionPipeline(sent.append, timeout_ms=20,
                                   compressor=slow, workers=2)
        try:
            pipe.set_enabled(True)
            original = soft_packet()
            t0 = time.perf_counter()
            pipe.forward(original)
            deadline = t0 + 0.5
            while not sent and time.perf_counter() < deadline:
                time.sleep(0.002)
            elapsed_ms = (time.perf_counter() - t0) * 1000
            self.assertTrue(sent, "超时后没有发出原包")
            self.assertEqual(sent, [original])
            # 预算约束：原包必须在 ~20ms（留调度余量 30ms）内发出。
            self.assertLess(elapsed_ms, 30.0,
                            f"原包发出耗时 {elapsed_ms:.1f}ms 超出预算")
            snap1 = pipe.snapshot()
            self.assertEqual(snap1["timeout_count"], 1)
            self.assertEqual(snap1["compressed_packets"], 0)
            # 放行迟到的压缩结果。
            barrier.set()
            deadline = time.time() + 1.0
            while time.time() < deadline:
                if pipe.snapshot()["late_results"] == 1:
                    break
                time.sleep(0.005)
            snap2 = pipe.snapshot()
            self.assertEqual(snap2["late_results"], 1)
            # 关键：迟到结果到达后仍然只发过一个包，没有重复发送。
            self.assertEqual(len(sent), 1)
            self.assertEqual(sent, [original])
            self.assertEqual(snap2["compressed_packets"], 0)
        finally:
            barrier.set()
            pipe.close()

    def test_turn_off_compression_new_packets_go_original(self):
        sent: list[bytes] = []
        pipe = CompressionPipeline(sent.append, timeout_ms=20)
        try:
            pipe.set_enabled(True)
            pipe.forward(soft_packet(1))
            self._wait_until(pipe, 1)
            self.assertEqual(pipe.snapshot()["compressed_packets"], 1)

            pipe.set_enabled(False)
            original = soft_packet(2)
            outcome = pipe.forward(original)
            self.assertEqual(outcome, OUT_ORIGINAL_DISABLED)
            self.assertIn(original, sent)
            self.assertEqual(peek_kind(sent[-1]), KIND_DATA)
        finally:
            pipe.close()

    def test_forward_never_blocks_on_slow_compressor(self):
        def slow(data: bytes) -> bytes:
            time.sleep(0.2)
            return build_compressed(data)

        sent: list[bytes] = []
        pipe = CompressionPipeline(sent.append, timeout_ms=20,
                                   compressor=slow, workers=2)
        try:
            pipe.set_enabled(True)
            t0 = time.perf_counter()
            for bid in range(1, 11):
                pipe.forward(soft_packet(bid))
            submit_ms = (time.perf_counter() - t0) * 1000
            # 业务线程只做 submit：10 个包的提交耗时与压缩耗时无关。
            self.assertLess(submit_ms, 100.0,
                            f"业务线程被压缩拖住 {submit_ms:.1f}ms")
            self._wait_until(pipe, 10)
            self.assertEqual(len(sent), 10)  # 每包恰好一份
        finally:
            pipe.close()

    def test_mixed_packets_interleave_and_conserve_count(self):
        sent: list[bytes] = []
        pipe = CompressionPipeline(sent.append, timeout_ms=20, workers=4)
        try:
            pipe.set_enabled(True)
            total = 24
            for bid in range(1, total + 1):
                pkt = soft_packet(bid) if bid % 2 else hard_packet(bid)
                pipe.forward(pkt)
            self._wait_until(pipe, total)
            snap = pipe.snapshot()
            self.assertEqual(
                snap["compressed_packets"] + snap["original_packets"], total)
            self.assertEqual(len(sent), total)
            self.assertEqual(snap["compressed_packets"], total // 2)
            # 交错到达的两种格式各自能独立还原。
            for datagram in sent:
                if peek_kind(datagram) == KIND_COMPRESSED:
                    _, restored = parse_compressed(datagram)
                    parse_packet(restored)
                else:
                    parse_packet(datagram)
        finally:
            pipe.close()

    def test_outcome_constants_stable(self):
        # 守护口径字符串，网页与文档依赖它们，改动需同步。
        self.assertEqual(OUT_COMPRESSED, "compressed")
        self.assertEqual(OUT_ORIGINAL_TIMEOUT, "original_timeout")
        self.assertEqual(OUT_ORIGINAL_NOT_SHORTER, "original_not_shorter")
        self.assertEqual(OUT_ORIGINAL_FAILED, "original_failed")
        self.assertEqual(OUT_ORIGINAL_DISABLED, "original_disabled")


if __name__ == "__main__":
    unittest.main()
