"""业务报文格式（业务端口与镜像端口使用同一份字节）。

GSUB1 报文头（网络字节序，共 30 字节）::

    magic        4s   b"GSB1"
    version      B    1
    kind         B    1=业务数据
    round_token  I    轮次令牌（随机 32 位，抓包台按它归属轮次）
    sample_id    I    样例批次号
    business_id  I    报文编号（对照主键，全局递增）
    seq          I    批内序号（从 0 开始）
    send_ns      Q    发送时刻（time.time_ns）
    payload      ...  业务载荷（0..1200 字节）

发送端把同一份字节分别发往业务端口与镜像端口；两个 UDP 目的端口由
配置决定。镜像端口收到的副本还带有 UDP 源端口，抓包台用它做源端口过滤。
接收端严格校验 magic/version/kind/长度，非法报文计入 parse_errors。
"""
from __future__ import annotations

import struct
import time
from dataclasses import dataclass

MAGIC = b"GSB1"
VERSION = 1
KIND_DATA = 1
PAYLOAD_MAX = 1200

HEADER = struct.Struct("!4sBBIIIIQ")
HEADER_SIZE = HEADER.size


class PacketFormatError(ValueError):
    pass


@dataclass(frozen=True)
class Packet:
    round_token: int
    sample_id: int
    business_id: int
    seq: int
    send_ns: int
    payload: bytes = b""

    @property
    def payload_len(self) -> int:
        return len(self.payload)


def build_packet(business_id: int, *, sample_id: int, seq: int,
                 round_token: int, payload: bytes = b"",
                 kind: int = KIND_DATA,
                 send_ns: int | None = None) -> bytes:
    if not 0 <= round_token <= 0xFFFFFFFF:
        raise PacketFormatError("round_token 超出 UInt32 范围")
    if not 0 <= sample_id <= 0xFFFFFFFF:
        raise PacketFormatError("sample_id 超出 UInt32 范围")
    if not 0 <= business_id <= 0xFFFFFFFF:
        raise PacketFormatError("business_id 超出 UInt32 范围")
    if not 0 <= seq <= 0xFFFFFFFF:
        raise PacketFormatError("seq 超出 UInt32 范围")
    if kind != KIND_DATA:
        raise PacketFormatError(f"未知报文类型 {kind}")
    if len(payload) > PAYLOAD_MAX:
        raise PacketFormatError("载荷超长")
    if send_ns is None:
        send_ns = time.time_ns()
    return HEADER.pack(MAGIC, VERSION, kind, round_token, sample_id,
                       business_id, seq, send_ns) + payload


def parse_packet(data: bytes) -> Packet:
    if len(data) < HEADER_SIZE:
        raise PacketFormatError("报文短于协议头")
    magic, version, kind, round_token, sample_id, business_id, seq, send_ns = \
        HEADER.unpack_from(data)
    if magic != MAGIC:
        raise PacketFormatError("magic 不匹配")
    if version != VERSION:
        raise PacketFormatError(f"不支持的版本 {version}")
    if kind != KIND_DATA:
        raise PacketFormatError(f"未知报文类型 {kind}")
    payload = data[HEADER_SIZE:]
    if len(payload) > PAYLOAD_MAX:
        raise PacketFormatError("载荷超长")
    return Packet(round_token=round_token, sample_id=sample_id,
                  business_id=business_id, seq=seq, send_ns=send_ns,
                  payload=payload)
