"""核心单元测试：队列满、暂停/恢复、换轮封存、在途旧副本。"""
from __future__ import annotations

import threading
import time
import unittest

from app.collector import CaptureHub, MirrorQueue


def push(hub: CaptureHub, rnd, start: int, count: int) -> None:
    for i in range(start, start + count):
        hub.record_business(round_token=rnd.token, source_port=rnd.source_port,
                            business_id=i, sample_id=1, seq=i, payload_len=8)
        hub.accept_mirror(round_token=rnd.token, source_port=rnd.source_port,
                          business_id=i, sample_id=1, seq=i, payload_len=8)


class QueueTests(unittest.TestCase):
    def test_offer_never_blocks_and_rejects_when_full(self):
        q = MirrorQueue(capacity=2)
        q.open_round(1)
        from app.collector import Mirror
        m = lambda i: Mirror(round_id=1, business_id=i,
                             sample_id=1, seq=i, payload_len=1,
                             enqueued_at=time.time())
        self.assertTrue(q.offer(m(1)))
        self.assertTrue(q.offer(m(2)))
        self.assertFalse(q.offer(m(3)))
        self.assertEqual(q.depth(1), 2)
        self.assertEqual([x.business_id for x in q.drain_round(1)], [1, 2])
        self.assertEqual(q.depth(1), 0)

    def test_offer_to_unknown_round_discards(self):
        q = MirrorQueue(capacity=2)
        from app.collector import Mirror
        m = Mirror(round_id=99, business_id=1, sample_id=1,
                   seq=0, payload_len=1, enqueued_at=time.time())
        self.assertFalse(q.offer(m))


class HubTests(unittest.TestCase):
    def test_queue_full_drops_copies_and_counts_reason(self):
        hub = CaptureHub(capacity=3, batch_size=1)
        rnd = hub.start_round(40000)
        push(hub, rnd, 1, 10)
        while hub.worker_step():
            pass
        hub.start_round(40000)
        detail = hub.round_detail(rnd.id)
        self.assertEqual(detail["business_received"], 10)
        self.assertEqual(detail["caught"], 3)
        self.assertEqual(detail["missed_total"], 7)
        self.assertEqual(detail["missed_by_reason"]["queue_full"], 7)
        self.assertEqual(detail["dropped_full"], 7)

    def test_business_path_does_not_depend_on_worker(self):
        hub = CaptureHub(capacity=1)
        rnd = hub.start_round(40000)
        t0 = time.perf_counter()
        push(hub, rnd, 1, 50)
        elapsed = time.perf_counter() - t0
        self.assertLess(elapsed, 0.5, "镜像入队阻塞了业务路径")
        self.assertEqual(len(hub.round_by_id(rnd.id).receipts), 50)

    def test_pause_blocks_reads_then_resume(self):
        hub = CaptureHub(capacity=16)
        rnd = hub.start_round(40000)
        hub.set_paused(True)
        push(hub, rnd, 1, 5)
        for _ in range(5):
            self.assertEqual(hub.worker_step(), 0)
        self.assertEqual(hub.caught_ids(rnd.id), set())
        hub.set_paused(False)
        while hub.worker_step():
            pass
        self.assertEqual(len(hub.caught_ids(rnd.id)), 5)

    def test_seal_counts_matched_but_unrecorded_as_missed(self):
        hub = CaptureHub(capacity=16, batch_size=1)
        rnd = hub.start_round(40000)
        push(hub, rnd, 1, 4)
        hub.worker_step()  # 只记下一条，其余留在队列
        caught_before = len(hub.caught_ids(rnd.id))
        self.assertEqual(caught_before, 1)
        hub.start_round(40000)
        detail = hub.round_detail(rnd.id)
        self.assertEqual(detail["caught"], caught_before)
        self.assertEqual(detail["missed_total"], 4 - caught_before)
        # 已匹配但没记下的，原因不是 queue_full
        self.assertEqual(detail["missed_by_reason"]["queue_full"], 0)
        self.assertGreater(detail["missed_by_reason"]["leftover_in_queue"]
                           + detail["missed_by_reason"]["sealed_not_recorded"],
                           0)

    def test_inflight_old_copy_cannot_change_seal_or_new_round(self):
        hub = CaptureHub(capacity=16)
        rnd = hub.start_round(40000)
        push(hub, rnd, 1, 4)
        # 模拟抓包线程已出队一份，但尚未提交
        inflight = hub.queue.pop_round(rnd.id, 1)
        self.assertEqual(len(inflight), 1)
        rnd2 = hub.start_round(40000)
        frozen = dict(hub.round_detail(rnd.id))
        hub.apply_catches(inflight)  # 在途旧副本晚到
        self.assertEqual(hub.round_detail(rnd.id), frozen,
                         "在途旧副本改动了封存结果")
        self.assertEqual(hub.caught_ids(rnd2.id), set(),
                         "在途旧副本进入了新轮")
        self.assertEqual(hub.snapshot()["late_copy_drops"], 1)

    def test_late_mirror_after_seal_is_rejected(self):
        hub = CaptureHub(capacity=16)
        rnd = hub.start_round(40000)
        push(hub, rnd, 1, 2)
        while hub.worker_step():
            pass
        hub.start_round(40000)
        frozen = dict(hub.round_detail(rnd.id))
        outcome = hub.accept_mirror(round_token=rnd.token, source_port=40000,
                                    business_id=99, sample_id=1, seq=99,
                                    payload_len=8)
        self.assertEqual(outcome, "late")
        self.assertEqual(hub.round_detail(rnd.id), frozen)
        self.assertEqual(hub.queue_depth(), 0)

    def test_source_port_filter(self):
        hub = CaptureHub(capacity=16)
        rnd = hub.start_round(40000)
        hub.record_business(round_token=rnd.token, source_port=40001,
                            business_id=1, sample_id=1, seq=0, payload_len=1)
        self.assertEqual(hub.accept_mirror(
            round_token=rnd.token, source_port=40001, business_id=1,
            sample_id=1, seq=0, payload_len=1), "mismatch")
        self.assertEqual(len(hub.round_by_id(rnd.id).receipts), 0)
        self.assertEqual(hub.round_by_id(rnd.id).port_mismatch, 2)

    def test_unknown_token_discarded(self):
        hub = CaptureHub(capacity=16)
        hub.start_round(40000)
        self.assertEqual(hub.accept_mirror(
            round_token=123456789, source_port=40000, business_id=1,
            sample_id=1, seq=0, payload_len=1), "unknown")
        self.assertEqual(hub.snapshot()["unknown_mirror_drops"], 1)

    def test_concurrent_business_and_round_switch(self):
        hub = CaptureHub(capacity=64)
        rnd = hub.start_round(40000)
        stop = threading.Event()

        def producer(base: int):
            i = 0
            while not stop.is_set():
                hub.record_business(round_token=rnd.token,
                                    source_port=40000,
                                    business_id=base + i, sample_id=1,
                                    seq=i, payload_len=4)
                hub.accept_mirror(round_token=rnd.token,
                                  source_port=40000,
                                  business_id=base + i, sample_id=1,
                                  seq=i, payload_len=4)
                i += 1
                if i >= 200:
                    return

        threads = [threading.Thread(target=producer, args=(b,))
                   for b in (0, 1000, 2000)]
        for t in threads:
            t.start()
        time.sleep(0.01)
        hub.stop_worker()
        rnd2 = hub.start_round(40000)
        for t in threads:
            t.join()
        detail = hub.round_detail(rnd.id)
        # 守恒：封存时业务已收 = 已抓到 + 漏抓
        self.assertEqual(detail["caught"] + detail["missed_total"],
                         detail["business_received"])
        # 换轮后旧副本不会出现在新轮
        self.assertEqual(hub.caught_ids(rnd2.id), set())


if __name__ == "__main__":
    unittest.main()
