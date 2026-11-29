"""UDP 旁路抓包台核心：轮次、有界镜像队列、抓包线程与封存。

数据流（旁路模型）
==================
::

    发送端 ──UDP──> [console 业务端口] ──立即转发(UDP)──> 落地端
       │                    │
       │                    └─ 登记业务收包（按报文编号）
       │
       └────UDP────> [console 镜像端口] -> 有界镜像队列 -> 抓包线程 -> 抓包结果

业务转发发生在业务登记、镜像投递之前；镜像端口有独立 socket 和线程，
入队只做一次有界 ``append``。因此镜像队列满、抓包端暂停或处理慢，都只
影响抓包结果，不阻塞业务转发。

术语
====
业务收包
    业务 UDP 端口实际收到的报文（按报文编号 business_id 记录）。
镜像副本
    镜像 UDP 端口实际收到的旁路副本（真实 UDP，不是内存拷贝）。
抓包结果
    抓包线程从镜像队列取出并「记下」的副本。
漏抓
    业务侧已收到、抓包侧没记下的报文；开新一轮封存旧轮时结算。
遥测丢包
    发送端清单里有、业务侧却没收到（发送端模拟上游丢包）。

关键规则
========
* 每个轮次有 32 位随机令牌，写进报文头；业务收包与镜像副本按令牌归属
  轮次，不依赖到达顺序。未知令牌的镜像副本直接丢弃并计数。
* ``accept_mirror`` 只做一次有界入队。桶满时丢弃副本、给该报文编号记
  ``dropped_full`` 并返回 ``full``；业务侧完全不经过这个队列。
* ``worker_step`` 先从队列出队，再（可选模拟处理耗时后）在锁内记下。
  若出队后旧轮被封存，这些「在途旧副本」提交时被拒绝，计入
  ``late_copy_drops``：不改动已冻结的封存快照，也不进入新轮队列。
* 封存旧轮时：旧轮队列里尚未取走的副本全部清出；业务已收到、抓包未记下
  的编号一律计为漏抓，按 queue_full / leftover_in_queue /
  sealed_not_recorded 归因；随后冻结快照，此后只读。
* 封存后到达旧轮的报文不再影响该轮：镜像副本按在途旧副本拒绝，业务报文
  仍会转发、仍会登记，但只计入 hub 级 ``late_business_by_round``。
* 暂停只让抓包线程停止读包；业务收包、转发、镜像入队照常。
"""
from __future__ import annotations

import itertools
import secrets
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Any, Iterable

MAX_ROUNDS = 300
MAX_RECEIPTS = 200000
MAX_LATE_IDS = 2000


@dataclass(frozen=True)
class Receipt:
    """业务侧收到报文的记录。"""

    business_id: int
    sample_id: int
    seq: int
    payload_len: int
    source_port: int
    received_at: float
    round_id: int | None
    round_token: int
    in_scope: bool
    late: bool


@dataclass(frozen=True)
class Mirror:
    """一份镜像副本；``round_id`` 在投递时确定，之后不可变。"""

    round_id: int
    business_id: int
    sample_id: int
    seq: int
    payload_len: int
    enqueued_at: float


@dataclass(frozen=True)
class CatchRecord:
    business_id: int
    sample_id: int
    seq: int
    payload_len: int
    caught_at: float
    queue_delay_ms: float


class MirrorQueue:
    """按轮次分桶的有界镜像队列。offer 永不阻塞。"""

    def __init__(self, capacity: int):
        if capacity <= 0:
            raise ValueError("queue capacity 必须为正数")
        self.capacity = capacity
        self._lock = threading.Lock()
        self._buckets: dict[int, deque[Mirror]] = {}

    def open_round(self, round_id: int) -> None:
        with self._lock:
            self._buckets[round_id] = deque()

    def offer(self, mirror: Mirror) -> bool:
        """True=入队，False=桶满或轮次已回收被丢弃。"""
        with self._lock:
            bucket = self._buckets.get(mirror.round_id)
            if bucket is None:
                return False
            if len(bucket) >= self.capacity:
                return False
            bucket.append(mirror)
            return True

    def pop_round(self, round_id: int, limit: int) -> list[Mirror]:
        with self._lock:
            bucket = self._buckets.get(round_id)
            if not bucket:
                return []
            return [bucket.popleft() for _ in range(min(limit, len(bucket)))]

    def push_front(self, round_id: int, batch: list[Mirror]) -> None:
        """把已出队但未记下的副本放回队首（暂停时使用）。"""
        with self._lock:
            bucket = self._buckets.get(round_id)
            if bucket is None or not batch:
                return
            bucket.extendleft(reversed(batch))

    def drain_round(self, round_id: int) -> list[Mirror]:
        with self._lock:
            bucket = self._buckets.pop(round_id, None)
            return list(bucket) if bucket else []

    def depth(self, round_id: int) -> int:
        with self._lock:
            return len(self._buckets.get(round_id, ()))


@dataclass
class Round:
    id: int
    token: int
    source_port: int
    created_at: float
    sealed: bool = False
    sealed_at: float | None = None
    offered: int = 0
    port_mismatch: int = 0
    receipts: dict[int, Receipt] = field(default_factory=dict)
    caught: dict[int, CatchRecord] = field(default_factory=dict)
    dropped_full: dict[int, float] = field(default_factory=dict)
    leftover_ids: set[int] = field(default_factory=set)
    leftover_count: int = 0
    frozen: dict[str, Any] | None = None


class CaptureHub:
    """抓包台核心。线程安全；worker 可手动驱动，便于测试。"""

    def __init__(self, capacity: int = 8, capture_delay_ms: float = 0.0,
                 batch_size: int = 32):
        if batch_size <= 0:
            raise ValueError("batch_size 必须为正数")
        self._lock = threading.RLock()
        self.queue = MirrorQueue(capacity)
        self.capacity = capacity
        self.batch_size = batch_size
        self.capture_delay_ms = max(0.0, float(capture_delay_ms))
        self._rounds: "OrderedDict[int, Round]" = OrderedDict()
        self._by_token: dict[int, Round] = {}
        self._current: Round | None = None
        self._next_round_id = itertools.count(1)
        self._receipts: "OrderedDict[int, Receipt]" = OrderedDict()
        self.paused = False
        self.late_copy_drops = 0
        self.late_by_round: dict[int, int] = {}
        self.late_ids_by_round: dict[int, list[int]] = {}
        self.late_business_by_round: dict[int, int] = {}
        self.unknown_mirror_drops = 0
        self.unknown_business = 0
        self.bad_mirrors = 0
        self._stop = threading.Event()
        self._worker: threading.Thread | None = None

    # -- 抓包线程 ---------------------------------------------------------
    def start_worker(self) -> None:
        if self._worker is not None:
            return
        self._stop.clear()
        self._worker = threading.Thread(target=self._worker_loop,
                                        name="capture-worker", daemon=True)
        self._worker.start()

    def stop_worker(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._worker is not None:
            self._worker.join(timeout=timeout)
            self._worker = None

    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            if self.worker_step() == 0:
                time.sleep(0.003)

    def worker_step(self) -> int:
        """抓包线程一步：出队一批当前轮副本、记下，返回处理条数。

        暂停时一步也不取。``capture_delay_ms`` 在出队与记下之间模拟处理
        耗时；这期间若被暂停，副本放回队首；若发生封存，提交时按在途旧
        副本拒绝。

        注意：判定「出队后是否遇到换轮」用的是 hub 锁内的当前轮，而不是
        出队前的快照——换轮与封存在同一把锁里完成，所以这里不会错过。
        """
        with self._lock:
            if self.paused or self._current is None:
                return 0
            rnd = self._current
        batch = self.queue.pop_round(rnd.id, self.batch_size)
        if not batch:
            return 0
        if self.capture_delay_ms:
            time.sleep(self.capture_delay_ms / 1000.0)
        with self._lock:
            if self.paused and not rnd.sealed:
                self.queue.push_front(rnd.id, batch)
                return 0
            self._commit_locked(batch)
        return len(batch)

    def apply_catches(self, batch: list[Mirror]) -> None:
        """提交一批已出队的副本（测试/诊断入口），规则与抓包线程一致。"""
        with self._lock:
            self._commit_locked(batch)

    def _commit_locked(self, batch: list[Mirror]) -> None:
        now = time.time()
        for m in batch:
            target = self._rounds.get(m.round_id)
            if (target is None or target.sealed
                    or target is not self._current):
                # 在途旧副本：不改封存结果，也不进新队列（按轮次分桶）。
                self._note_late_copy_locked(m.round_id, m.business_id)
                continue
            target.caught[m.business_id] = CatchRecord(
                business_id=m.business_id,
                sample_id=m.sample_id,
                seq=m.seq,
                payload_len=m.payload_len,
                caught_at=now,
                queue_delay_ms=max(0.0, (now - m.enqueued_at) * 1000.0),
            )

    def _note_late_copy_locked(self, round_id: int,
                               business_id: int) -> None:
        self.late_copy_drops += 1
        self.late_by_round[round_id] = self.late_by_round.get(round_id, 0) + 1
        ids = self.late_ids_by_round.setdefault(round_id, [])
        if len(ids) < MAX_LATE_IDS:
            ids.append(business_id)

    # -- 业务收包 ---------------------------------------------------------
    def record_business(self, *, round_token: int, source_port: int,
                        business_id: int, sample_id: int, seq: int,
                        payload_len: int) -> Receipt:
        """业务接收线程登记一次真实收包（不阻塞、不碰镜像队列）。"""
        now = time.time()
        with self._lock:
            rnd = self._by_token.get(round_token)
            round_id: int | None = None
            in_scope = False
            late = False
            if rnd is not None:
                round_id = rnd.id
                if rnd.sealed:
                    late = True
                    self.late_business_by_round[rnd.id] = \
                        self.late_business_by_round.get(rnd.id, 0) + 1
                elif source_port != rnd.source_port:
                    rnd.port_mismatch += 1
                else:
                    in_scope = True
                    rnd.receipts.setdefault(business_id, Receipt(
                        business_id=business_id, sample_id=sample_id,
                        seq=seq, payload_len=payload_len,
                        source_port=source_port, received_at=now,
                        round_id=rnd.id, round_token=round_token,
                        in_scope=True, late=False))
            else:
                self.unknown_business += 1
            receipt = Receipt(
                business_id=business_id, sample_id=sample_id, seq=seq,
                payload_len=payload_len, source_port=source_port,
                received_at=now, round_id=round_id, round_token=round_token,
                in_scope=in_scope, late=late)
            self._receipts[business_id] = receipt
            self._receipts.move_to_end(business_id)
            while len(self._receipts) > MAX_RECEIPTS:
                self._receipts.popitem(last=False)
            return receipt

    # -- 镜像收包 ---------------------------------------------------------
    def accept_mirror(self, *, round_token: int, source_port: int,
                      business_id: int, sample_id: int, seq: int,
                      payload_len: int) -> str:
        """镜像端口收到一份副本。返回：

        ``queued`` 已入队 / ``full`` 队列满丢弃 / ``late`` 在途旧副本被拒 /
        ``unknown`` 未知令牌 / ``mismatch`` 源端口不符。
        只有 queued 会进入抓包结果。
        """
        now = time.time()
        with self._lock:
            rnd = self._by_token.get(round_token)
            if rnd is None:
                self.unknown_mirror_drops += 1
                return "unknown"
            if rnd.sealed:
                self._note_late_copy_locked(rnd.id, business_id)
                return "late"
            if source_port != rnd.source_port:
                rnd.port_mismatch += 1
                return "mismatch"
            rnd.offered += 1
            mirror = Mirror(round_id=rnd.id, business_id=business_id,
                            sample_id=sample_id, seq=seq,
                            payload_len=payload_len, enqueued_at=now)
            if not self.queue.offer(mirror):
                rnd.dropped_full.setdefault(business_id, now)
                return "full"
            return "queued"

    def note_bad_mirror(self) -> None:
        with self._lock:
            self.bad_mirrors += 1

    # -- 轮次 -------------------------------------------------------------
    def start_round(self, source_port: int) -> Round:
        """开新一轮；若已有当前轮，先封存。"""
        if not 0 <= source_port <= 65535:
            raise ValueError("源端口必须在 0..65535")
        with self._lock:
            if self._current is not None:
                self._seal_locked(self._current)
            rnd = Round(id=next(self._next_round_id),
                        token=self._fresh_token_locked(),
                        source_port=source_port, created_at=time.time())
            self._rounds[rnd.id] = rnd
            self._by_token[rnd.token] = rnd
            self.queue.open_round(rnd.id)
            self._current = rnd
            self._evict_locked()
            return rnd

    def seal_current(self) -> Round | None:
        """封存当前轮（不自动开新轮），用于暂停调查后收尾。"""
        with self._lock:
            if self._current is None:
                return None
            rnd = self._current
            self._seal_locked(rnd)
            self._current = None
            return rnd

    def _seal_locked(self, rnd: Round) -> None:
        rnd.sealed = True
        rnd.sealed_at = time.time()
        leftovers = self.queue.drain_round(rnd.id)
        rnd.leftover_ids = {m.business_id for m in leftovers}
        rnd.leftover_count = len(leftovers)
        missed = sorted(set(rnd.receipts) - set(rnd.caught))
        reasons = {"queue_full": 0, "leftover_in_queue": 0,
                   "sealed_not_recorded": 0}
        for bid in missed:
            if bid in rnd.dropped_full:
                reasons["queue_full"] += 1
            elif bid in rnd.leftover_ids:
                reasons["leftover_in_queue"] += 1
            else:
                reasons["sealed_not_recorded"] += 1
        rnd.frozen = {
            "id": rnd.id,
            "token": rnd.token,
            "source_port": rnd.source_port,
            "created_at": rnd.created_at,
            "sealed_at": rnd.sealed_at,
            "state": "sealed",
            "sealed": True,
            "offered": rnd.offered,
            "port_mismatch": rnd.port_mismatch,
            "business_received": len(rnd.receipts),
            "caught": len(rnd.caught),
            "dropped_full": len(rnd.dropped_full),
            "leftover": rnd.leftover_count,
            "missed_total": len(missed),
            "missed_by_reason": reasons,
            "queue_depth": 0,
        }

    def _fresh_token_locked(self) -> int:
        while True:
            token = secrets.randbits(32)
            if token and token not in self._by_token:
                return token

    def _evict_locked(self) -> None:
        while len(self._rounds) > MAX_ROUNDS:
            rid = next(iter(self._rounds))
            if self._current is not None and rid == self._current.id:
                break
            rnd = self._rounds.pop(rid)
            self._by_token.pop(rnd.token, None)

    # -- 查询 -------------------------------------------------------------
    def current_round(self) -> Round | None:
        with self._lock:
            return self._current

    def round_by_id(self, round_id: int) -> Round | None:
        with self._lock:
            return self._rounds.get(round_id)

    def round_by_token(self, token: int) -> Round | None:
        with self._lock:
            return self._by_token.get(token)

    def receipt(self, business_id: int) -> Receipt | None:
        with self._lock:
            return self._receipts.get(business_id)

    def queue_depth(self, round_id: int | None = None) -> int:
        with self._lock:
            if round_id is not None:
                return self.queue.depth(round_id)
            return self.queue.depth(self._current.id) if self._current else 0

    def set_paused(self, paused: bool) -> None:
        with self._lock:
            self.paused = bool(paused)

    def caught_ids(self, round_id: int) -> set[int]:
        with self._lock:
            rnd = self._rounds.get(round_id)
            return set(rnd.caught) if rnd else set()

    def lookup_many(self, business_ids: Iterable[int]
                    ) -> dict[int, dict[str, Any]]:
        """按编号汇总业务收包与各轮抓包结果（对照用）。"""
        wanted = list(dict.fromkeys(business_ids))
        out: dict[int, dict[str, Any]] = {
            bid: {"business_id": bid, "receipt": None, "rounds": []}
            for bid in wanted
        }
        if not wanted:
            return out
        with self._lock:
            unresolved = set(wanted)
            for bid in wanted:
                rec = self._receipts.get(bid)
                if rec is not None:
                    out[bid]["receipt"] = {
                        "sample_id": rec.sample_id,
                        "seq": rec.seq,
                        "payload_len": rec.payload_len,
                        "source_port": rec.source_port,
                        "received_at": rec.received_at,
                        "round_id": rec.round_id,
                        "in_scope": rec.in_scope,
                        "late": rec.late,
                    }
            for rid, rnd in self._rounds.items():
                for bid in list(unresolved):
                    caught = rnd.caught.get(bid)
                    # 业务收包也按业务编号定位：只要业务侧本轮收到过该编号，
                    # 即使本轮的镜像副本全部丢失，也要给出漏抓结论。
                    if caught is not None:
                        entry = {"round_id": rid, "sealed": rnd.sealed,
                                 "caught": True,
                                 "caught_at": caught.caught_at,
                                 "queue_delay_ms": caught.queue_delay_ms,
                                 "reason": None}
                    elif bid in rnd.dropped_full:
                        entry = {"round_id": rid, "sealed": rnd.sealed,
                                 "caught": False, "caught_at": None,
                                 "queue_delay_ms": None,
                                 "reason": "queue_full"}
                    elif rnd.sealed and bid in rnd.leftover_ids:
                        entry = {"round_id": rid, "sealed": True,
                                 "caught": False, "caught_at": None,
                                 "queue_delay_ms": None,
                                 "reason": "leftover_in_queue"}
                    elif rnd.sealed and bid in rnd.receipts:
                        entry = {"round_id": rid, "sealed": True,
                                 "caught": False, "caught_at": None,
                                 "queue_delay_ms": None,
                                 "reason": "sealed_not_recorded"}
                    elif bid in rnd.receipts:
                        entry = {"round_id": rid, "sealed": False,
                                 "caught": False, "caught_at": None,
                                 "queue_delay_ms": None,
                                 "reason": "pending"}
                    else:
                        continue
                    out[bid]["rounds"].append(entry)
                    if entry["reason"] != "pending":
                        unresolved.discard(bid)
            return out

    # -- 快照 -------------------------------------------------------------
    def round_detail(self, round_id: int) -> dict[str, Any] | None:
        """某轮明细：业务收包、是否抓到、漏抓原因。封存后完全只读。"""
        with self._lock:
            rnd = self._rounds.get(round_id)
            if rnd is None:
                return None
            base = self._round_public(rnd)
            rows = []
            for bid, r in sorted(rnd.receipts.items()):
                caught = rnd.caught.get(bid)
                if caught is not None:
                    reason = None
                elif bid in rnd.dropped_full:
                    reason = "queue_full"
                elif rnd.sealed and bid in rnd.leftover_ids:
                    reason = "leftover_in_queue"
                elif rnd.sealed:
                    reason = "sealed_not_recorded"
                else:
                    reason = "pending"
                rows.append({
                    "business_id": bid,
                    "sample_id": r.sample_id,
                    "seq": r.seq,
                    "payload_len": r.payload_len,
                    "received_at": r.received_at,
                    "caught": caught is not None,
                    "queue_delay_ms":
                        caught.queue_delay_ms if caught else None,
                    "reason": reason,
                })
            base["rows"] = rows
            return base

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "paused": self.paused,
                "queue_capacity": self.capacity,
                "queue_depth": (self.queue.depth(self._current.id)
                                if self._current else 0),
                "current_round": self._current.id if self._current else None,
                "late_copy_drops": self.late_copy_drops,
                "late_by_round": dict(self.late_by_round),
                "late_ids_by_round":
                    {k: list(v) for k, v in self.late_ids_by_round.items()},
                "late_business_by_round":
                    dict(self.late_business_by_round),
                "unknown_mirror_drops": self.unknown_mirror_drops,
                "unknown_business": self.unknown_business,
                "bad_mirrors": self.bad_mirrors,
                "receipts": len(self._receipts),
                "rounds": [self._round_public(rnd)
                           for rnd in reversed(self._rounds.values())],
            }

    def _round_public(self, rnd: Round) -> dict[str, Any]:
        if rnd.frozen is not None:
            # 封存结果不可变；在途旧副本只反映在 hub 级计数里。
            return dict(rnd.frozen)
        missed = set(rnd.receipts) - set(rnd.caught)
        reasons = {"queue_full": 0, "leftover_in_queue": 0,
                   "sealed_not_recorded": 0}
        for bid in missed:
            if bid in rnd.dropped_full:
                reasons["queue_full"] += 1
        return {
            "id": rnd.id,
            "token": rnd.token,
            "source_port": rnd.source_port,
            "created_at": rnd.created_at,
            "sealed_at": None,
            "state": "active",
            "sealed": False,
            "offered": rnd.offered,
            "port_mismatch": rnd.port_mismatch,
            "business_received": len(rnd.receipts),
            "caught": len(rnd.caught),
            "dropped_full": len(rnd.dropped_full),
            "leftover": 0,
            "missed_total": len(missed),
            "missed_by_reason": reasons,
            "queue_depth": self.queue.depth(rnd.id),
        }

    # -- 测试辅助 ----------------------------------------------------------
    def wait_until(self, predicate, timeout: float = 2.0,
                   interval: float = 0.005) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(interval)
        return predicate()
