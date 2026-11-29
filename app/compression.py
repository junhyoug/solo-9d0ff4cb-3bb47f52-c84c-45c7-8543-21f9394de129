"""出口逐包无损压缩管线。

业务 UDP 线程每收到一个合法 kind=1 报文就调用 :meth:`CompressionPipeline.forward`，
本模块负责决定这一个包最终以哪种格式发往落地端：

* 压缩开关关闭：调用线程内立即按原格式转发，不等任何东西；
* 压缩开关打开：把 zlib 压缩提交到线程池，业务线程立刻返回继续收包；
  一个独立的调度线程在 **20ms 预算内** 等待结果：
    - 预算内拿到结果，且「压缩封装（含新增封装头）比原 UDP 载荷短」→
      发压缩包；
    - 压缩失败、结果未变短 → 发原包；
    - 到预算时刻仍没有结果（超时）→ 立即发原包；此后迟到的压缩结果只做
      统计、**绝不再次发送**，保证每个报文恰好发一个 UDP 包。

设计要点
========
* 业务线程只做一次 ``submit``（永不阻塞在压缩上），收包不被压缩拖住；
* 所有发送都在调度线程串行完成，状态（pending/done/timed_out）由调度
  线程独占，无需给每个包加锁；开关本身是一个带锁的布尔量；
* 线程池打满等异常情况下 submit 失败，直接在业务线程发原包（等价于
  「压缩失败」路径），业务连通性永远优先；
* 压缩函数可通过构造参数替换，测试里用睡眠压缩稳定复现「结果迟到」。
"""
from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable

from .protocol import PacketFormatError, build_compressed

log = logging.getLogger(__name__)

# 发送结果分类（也作为网页/快照里的口径）。
OUT_ORIGINAL_DISABLED = "original_disabled"      # 开关关，直接原文
OUT_COMPRESSED = "compressed"                    # 压缩且变短，发压缩包
OUT_ORIGINAL_NOT_SHORTER = "original_not_shorter"  # 压了但没变短
OUT_ORIGINAL_FAILED = "original_failed"          # 压缩/封装异常
OUT_ORIGINAL_TIMEOUT = "original_timeout"        # 20ms 内没结果
OUT_ORIGINAL_BUSY = "original_busy"              # 线程池/队列拒单
OUT_ORIGINAL_SEND_ERROR = "original_send_error"  # 原文发送失败
OUT_COMPRESSED_SEND_ERROR_FALLBACK = (
    "compressed_send_error_fallback")            # 压缩包发送失败，补一发原文

DEFAULT_TIMEOUT_MS = 20.0
DEFAULT_WORKERS = 4
# 待决任务上限：极端拥塞时超过它的新包直接走原文，防止内存无界增长。
DEFAULT_MAX_PENDING = 4096


@dataclass(frozen=True)
class _Job:
    data: bytes                 # 原 kind=1 报文（最终要发的原文）
    deadline: float             # 本包 20ms 预算截止时刻（perf_counter）
    received_at: float          # 业务口收到时刻（perf_counter）
    future: object              # concurrent.futures.Future


def _default_compress(data: bytes) -> bytes:
    return build_compressed(data)


class CompressionPipeline:
    """出口压缩决策与发送的状态机。线程安全。"""

    def __init__(self, sender: Callable[[bytes], None],
                 *, timeout_ms: float = DEFAULT_TIMEOUT_MS,
                 workers: int = DEFAULT_WORKERS,
                 max_pending: int = DEFAULT_MAX_PENDING,
                 compressor: Callable[[bytes], bytes] | None = None,
                 enabled: bool = False,
                 time_func: Callable[[], float] = time.perf_counter):
        if timeout_ms <= 0:
            raise ValueError("timeout_ms 必须为正数")
        if workers <= 0:
            raise ValueError("workers 必须为正数")
        self._sender = sender
        self._timeout_s = timeout_ms / 1000.0
        self.timeout_ms = float(timeout_ms)
        self._max_pending = max_pending
        self._compress = compressor or _default_compress
        self._clock = time_func
        self._enabled = bool(enabled)
        self._gate = threading.Lock()

        self._pool = ThreadPoolExecutor(max_workers=workers,
                                        thread_name_prefix="compress")
        self._cond = threading.Condition()
        self._pending: dict[object, _Job] = {}
        # 已超时发原文、但压缩结果可能还没跑完的 future；结果真正到达时
        # 由 done 回调计入 late_results，证明迟到结果不会再发一次。
        self._timed_out: set[object] = set()
        self._stop = threading.Event()
        self._dispatcher = threading.Thread(target=self._dispatch_loop,
                                            name="compress-dispatch",
                                            daemon=True)
        self._dispatcher.start()

        # -- 统计（自有锁；发送热路径只在这里短暂持锁）------------------
        self._stats_lock = threading.Lock()
        self.compressed_packets = 0
        self.original_packets = 0
        self.compressed_udp_bytes = 0     # 实际发出去的压缩包 UDP 载荷字节
        self.original_udp_bytes = 0       # 实际发出去的原包 UDP 载荷字节
        self.timeout_count = 0
        self.not_shorter_count = 0
        self.failed_count = 0
        self.late_results = 0             # 超时后才到、被作废的压缩结果
        self.busy_count = 0
        self.send_error_count = 0
        self.max_wait_us = 0.0            # 从收包到实际发送的最长耗时

        # 预热工作线程：线程池默认懒启动，首个真实包若赶上线程创建，会白白
        # 吃掉 20ms 预算的大部分；这里提前把 worker 线程拉起来。
        for fut in [self._pool.submit(lambda: None) for _ in range(workers)]:
            try:
                fut.result(timeout=5.0)
            except Exception:  # noqa: BLE001 - 预热失败不影响正确性
                pass

    # -- 开关 -------------------------------------------------------------
    @property
    def enabled(self) -> bool:
        with self._gate:
            return self._enabled

    def set_enabled(self, enabled: bool) -> bool:
        """值班页开关。关掉后新收报文直接原文转发；在途包仍按原预算收尾。"""
        with self._gate:
            self._enabled = bool(enabled)
            return self._enabled

    # -- 业务线程入口 ------------------------------------------------------
    def forward(self, data: bytes) -> str:
        """转发一个完整 kind=1 报文，返回该包的最终发送分类。

        本方法保证不被压缩计算阻塞：关闭时直接发原文；开启时只做一次
        非阻塞 ``submit`` 即返回，发送与超时由调度线程完成。
        """
        now = self._clock()
        if not self.enabled:
            self._send_original(data, OUT_ORIGINAL_DISABLED, now)
            return OUT_ORIGINAL_DISABLED
        with self._cond:
            saturated = len(self._pending) >= self._max_pending
        if saturated:
            # 软上限：极端拥塞时新包直接走原文，防止待决队列无界增长。
            with self._stats_lock:
                self.busy_count += 1
            self._send_original(data, OUT_ORIGINAL_BUSY, now)
            return OUT_ORIGINAL_BUSY
        try:
            future = self._pool.submit(self._compress, data)
        except RuntimeError:
            # 线程池已关闭等极端情况：业务连通性优先。
            with self._stats_lock:
                self.busy_count += 1
            self._send_original(data, OUT_ORIGINAL_BUSY, now)
            return OUT_ORIGINAL_BUSY
        job = _Job(data=data, deadline=now + self._timeout_s,
                   received_at=now, future=future)
        with self._cond:
            self._pending[future] = job
            # future 完成时主动唤醒调度线程：不能依赖条件变量的 50ms 轮询
            # 粒度，否则毫秒级完成的压缩也会被白白拖到超时。
            future.add_done_callback(self._on_future_done)
            self._cond.notify()
        return "submitted"

    def _on_future_done(self, future: object) -> None:
        # 线程池工作线程内执行：只做一次唤醒，实际处理仍在调度线程，
        # 保证所有发送与状态变更串行、无需额外加锁。
        with self._cond:
            self._cond.notify()

    # -- 调度线程 ----------------------------------------------------------
    def _dispatch_loop(self) -> None:
        cond = self._cond
        while not self._stop.is_set():
            with cond:
                while not self._pending and not self._stop.is_set():
                    cond.wait(timeout=0.05)
                if self._stop.is_set():
                    return
                now = self._clock()
                due = [j for j in self._pending.values()
                       if j.deadline <= now]
                wait = min((j.deadline - now for j in self._pending.values()),
                           default=0.05)
            if self._stop.is_set():
                return
            if due:
                for job in due:
                    if self._stop.is_set():
                        return
                    self._handle_due(job)
                continue
            # 没有到点的包：在条件变量上睡到最近截止时刻，有新包会被唤醒。
            with cond:
                cond.wait(timeout=max(0.0, min(wait, 0.05)))
            if self._stop.is_set():
                return
            # 先收割已完成的，再统一处理超时，缩短正常路径等待。
            self._reap_done()
            self._handle_timeouts()

    def _reap_done(self) -> None:
        if self._stop.is_set():
            return
        with self._cond:
            done = [j for j in self._pending.values() if j.future.done()]
        for job in done:
            self._handle_done(job)

    def _handle_timeouts(self) -> None:
        if self._stop.is_set():
            return
        now = self._clock()
        with self._cond:
            timed_out = [j for j in self._pending.values()
                         if j.deadline <= now]
        for job in timed_out:
            self._handle_timeout(job)

    def _handle_due(self, job: _Job) -> None:
        if job.future.done():
            self._handle_done(job)
        else:
            self._handle_timeout(job)

    def _on_late_result(self, future: object) -> None:
        """future 完成回调：只对已超时的任务触发，登记后吞掉结果。"""
        with self._cond:
            was_late = future in self._timed_out
            if was_late:
                self._timed_out.discard(future)
        if not was_late:
            return
        self._safe_consume(future)
        with self._stats_lock:
            self.late_results += 1

    def _handle_done(self, job: _Job) -> None:
        with self._cond:
            if job.future not in self._pending:
                return  # 已被超时路径接管
            self._pending.pop(job.future)
        now = self._clock()
        if now > job.deadline:
            # 结果在截止之后才被调度线程看到：按超时处理，结果作废。
            self._mark_timeout(job)
            self._send_original(job.data, OUT_ORIGINAL_TIMEOUT,
                                job.received_at)
            return
        try:
            envelope = job.future.result()
            if not isinstance(envelope, (bytes, bytearray)):
                raise PacketFormatError("压缩结果不是字节串")
            envelope = bytes(envelope)
        except Exception:  # noqa: BLE001 - 任何压缩异常都回退原文
            log.exception("压缩失败，回退原文 business 包长度=%d",
                          len(job.data))
            with self._stats_lock:
                self.failed_count += 1
            self._send_original(job.data, OUT_ORIGINAL_FAILED,
                                job.received_at)
            return
        # 核心口径：压缩封装（含新增封装头）必须严格短于原 UDP 载荷。
        if len(envelope) >= len(job.data):
            with self._stats_lock:
                self.not_shorter_count += 1
            self._send_original(job.data, OUT_ORIGINAL_NOT_SHORTER,
                                job.received_at)
            return
        self._send_envelope(job, envelope)

    def _mark_timeout(self, job: _Job) -> None:
        with self._stats_lock:
            self.timeout_count += 1
        with self._cond:
            self._timed_out.add(job.future)
        # 回调若已在执行（结果与超时几乎同时），集合计数以回调内判断为准。
        job.future.add_done_callback(self._on_late_result)

    def _handle_timeout(self, job: _Job) -> None:
        with self._cond:
            if job.future not in self._pending:
                return  # 已被完成路径处理
            self._pending.pop(job.future)
        self._mark_timeout(job)
        # 不 cancel：让压缩在后台跑完，由 done 回调证明它被作废；即使
        # future 已在运行，cancel() 也拦不住，状态机才是正确性来源。
        self._send_original(job.data, OUT_ORIGINAL_TIMEOUT, job.received_at)

    @staticmethod
    def _safe_consume(future: object) -> None:
        try:
            future.result()
        except Exception:  # noqa: BLE001 - 迟到结果的异常无人需要
            pass

    # -- 实际发送 ----------------------------------------------------------
    def _send_envelope(self, job: _Job, envelope: bytes) -> None:
        try:
            self._sender(envelope)
        except OSError:
            log.exception("压缩包发送失败，补发原文")
            with self._stats_lock:
                self.send_error_count += 1
            # 压缩包没发出去才允许补发原文；若异常发生在发送之后仍可能
            # 产生重复，UDP 语义下选择保连通，并单独计数暴露。
            self._send_original(job.data,
                                OUT_COMPRESSED_SEND_ERROR_FALLBACK,
                                job.received_at)
            return
        with self._stats_lock:
            self.compressed_packets += 1
            self.compressed_udp_bytes += len(envelope)
            self._note_wait_locked(job.received_at)

    def _send_original(self, data: bytes, outcome: str,
                       received_at: float | None = None) -> None:
        try:
            self._sender(data)
        except OSError:
            log.exception("原文发送失败")
            with self._stats_lock:
                self.send_error_count += 1
            outcome = OUT_ORIGINAL_SEND_ERROR
        with self._stats_lock:
            self.original_packets += 1
            self.original_udp_bytes += len(data)
            if received_at is not None:
                self._note_wait_locked(received_at)

    def _note_wait_locked(self, received_at: float) -> None:
        waited_us = (self._clock() - received_at) * 1e6
        if waited_us > self.max_wait_us:
            self.max_wait_us = waited_us

    # -- 快照与关闭 --------------------------------------------------------
    def snapshot(self) -> dict:
        with self._stats_lock:
            return {
                "enabled": self.enabled,
                "timeout_ms": self.timeout_ms,
                "pending": len(self._pending),
                "compressed_packets": self.compressed_packets,
                "original_packets": self.original_packets,
                "compressed_udp_bytes": self.compressed_udp_bytes,
                "original_udp_bytes": self.original_udp_bytes,
                "timeout_count": self.timeout_count,
                "not_shorter_count": self.not_shorter_count,
                "failed_count": self.failed_count,
                "late_results": self.late_results,
                "busy_count": self.busy_count,
                "send_error_count": self.send_error_count,
                "max_wait_us": round(self.max_wait_us, 1),
            }

    def close(self, timeout: float = 2.0) -> None:
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        self._dispatcher.join(timeout=timeout)
        # 关闭时仍在排队的包不能丢：全部按原文补发（进程退出场景才会走到）。
        with self._cond:
            leftovers = list(self._pending.values())
            self._pending.clear()
            stale = list(self._timed_out)
            self._timed_out.clear()
        for job in leftovers:
            self._send_original(job.data, OUT_ORIGINAL_DISABLED,
                                job.received_at)
        for future in stale:
            self._safe_consume(future)
        # wait=True 等在途压缩任务真正结束，避免短生命周期管线（如测试）
        # 留下后台线程与后续实例争抢执行资源。
        self._pool.shutdown(wait=True, cancel_futures=True)


def envelope_is_shorter(original: bytes, envelope: bytes) -> bool:
    """口径函数：压缩封装（含新增头）严格短于原 UDP 报文才划算。"""
    return len(envelope) < len(original)


# 供外部按发送结果分类引用，避免散落魔数。
__all__ = ["CompressionPipeline", "envelope_is_shorter",
           "OUT_COMPRESSED", "OUT_ORIGINAL_DISABLED",
           "OUT_ORIGINAL_NOT_SHORTER", "OUT_ORIGINAL_FAILED",
           "OUT_ORIGINAL_TIMEOUT", "OUT_ORIGINAL_BUSY",
           "OUT_ORIGINAL_SEND_ERROR",
           "OUT_COMPRESSED_SEND_ERROR_FALLBACK",
           "DEFAULT_TIMEOUT_MS"]
