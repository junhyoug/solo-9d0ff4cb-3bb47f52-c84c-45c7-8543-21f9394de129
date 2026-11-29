"""业务报文格式（业务端口与镜像端口使用同一份字节）。

GSUB1 报文头（网络字节序，共 30 字节）::

    magic        4s   b"GSB1"
    version      B    1
    kind         B    1=业务数据（原文），2=压缩封装（见 build_compressed）
    round_token  I    轮次令牌（随机 32 位，抓包台按它归属轮次）
    sample_id    I    样例批次号
    business_id  I    报文编号（对照主键，全局递增）
    seq          I    批内序号（从 0 开始）
    send_ns      Q    发送时刻（time.time_ns）
    payload      ...  业务载荷（0..1200 字节）

发送端把同一份字节分别发往业务端口与镜像端口；两个 UDP 目的端口由
配置决定。镜像端口收到的副本还带有 UDP 源端口，抓包台用它做源端口过滤。
接收端严格校验 magic/version/kind/长度，非法报文计入 parse_errors。

压缩封装（kind=2）：对整个 kind=1 报文做 zlib 压缩，外加 12 字节扩展头
（原长度/CRC32/压缩长度/算法/等级），公共 GSB1 头逐字段复制自原文。
落地端 parse_compressed 仅凭单个 UDP 包即可独立还原出原 kind=1 字节，
两种格式可在同一端口交错到达、逐包独立处理。
"""
from __future__ import annotations

import struct
import time
import zlib
from dataclasses import dataclass

MAGIC = b"GSB1"
VERSION = 1
KIND_DATA = 1
KIND_COMPRESSED = 2
PAYLOAD_MAX = 1200

HEADER = struct.Struct("!4sBBIIIIQ")
HEADER_SIZE = HEADER.size

# 压缩扩展头（接在 30 字节 GSB1 公共头之后）：
# orig_len H, crc32 I, comp_len I, method B, level B -> 2+4+4+1+1 = 12 字节。
COMP_META = struct.Struct("!HIIBB")
COMP_META_SIZE = COMP_META.size
COMPRESSION_METHOD_ZLIB = 1
ZLIB_LEVEL = 6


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


# ---------------------------------------------------------------- 压缩封装
def zlib_compress(original: bytes, level: int = ZLIB_LEVEL) -> bytes:
    """对整个 kind=1 报文做 zlib 无损压缩。"""
    return zlib.compress(original, level)


def build_compressed(original: bytes, *, level: int = ZLIB_LEVEL) -> bytes:
    """把一个完整的 kind=1 报文包装成 kind=2 压缩封装。

    公共 GSB1 头逐字段复制自原文（仅 kind 改为 2），因此落地端即使解压
    失败，也能按报文编号登记异常；扩展头带原长度与 CRC32，还原后逐字节
    校验，保证无损。
    """
    if len(original) < HEADER_SIZE:
        raise PacketFormatError("待压缩报文短于协议头")
    magic, version, kind, round_token, sample_id, business_id, seq, send_ns = \
        HEADER.unpack_from(original)
    if magic != MAGIC or version != VERSION or kind != KIND_DATA:
        raise PacketFormatError("只允许压缩 kind=1 业务报文")
    if len(original) > HEADER_SIZE + PAYLOAD_MAX:
        raise PacketFormatError("待压缩报文超长")
    zdata = zlib_compress(original, level)
    meta = COMP_META.pack(len(original), zlib.crc32(original) & 0xFFFFFFFF,
                          len(zdata), COMPRESSION_METHOD_ZLIB, level)
    return (HEADER.pack(MAGIC, VERSION, KIND_COMPRESSED, round_token,
                        sample_id, business_id, seq, send_ns)
            + meta + zdata)


def parse_compressed(data: bytes) -> tuple[Packet, bytes]:
    """解析 kind=2 封装并还原原 kind=1 报文。

    返回 ``(头部 Packet, 还原后的原文字节)``；任何长度、算法、CRC、原文
    魔数/版本/类型不符都抛 :class:`PacketFormatError`，由调用方计入
    parse_errors，绝不把损坏字节当原文登记。
    """
    if len(data) < HEADER_SIZE + COMP_META_SIZE:
        raise PacketFormatError("压缩封装短于协议头")
    magic, version, kind, round_token, sample_id, business_id, seq, send_ns = \
        HEADER.unpack_from(data)
    if magic != MAGIC:
        raise PacketFormatError("magic 不匹配")
    if version != VERSION:
        raise PacketFormatError(f"不支持的版本 {version}")
    if kind != KIND_COMPRESSED:
        raise PacketFormatError(f"不是压缩封装，kind={kind}")
    orig_len, crc, comp_len, method, level = COMP_META.unpack_from(
        data, HEADER_SIZE)
    if method != COMPRESSION_METHOD_ZLIB:
        raise PacketFormatError(f"未知压缩算法 {method}")
    zdata = data[HEADER_SIZE + COMP_META_SIZE:]
    if len(zdata) != comp_len:
        raise PacketFormatError(
            f"压缩数据长度不符：声明 {comp_len}，实际 {len(zdata)}")
    try:
        original = zlib.decompress(zdata)
    except zlib.error as exc:
        raise PacketFormatError(f"zlib 解压失败: {exc}") from exc
    if len(original) != orig_len:
        raise PacketFormatError(
            f"还原长度不符：声明 {orig_len}，实际 {len(original)}")
    if (zlib.crc32(original) & 0xFFFFFFFF) != crc:
        raise PacketFormatError("CRC32 校验失败，报文已损坏")
    # 还原结果必须仍是合法的 kind=1 报文，且头部编号与封装一致。
    pkt = parse_packet(original)
    if (pkt.round_token != round_token or pkt.sample_id != sample_id
            or pkt.business_id != business_id or pkt.seq != seq
            or pkt.send_ns != send_ns):
        raise PacketFormatError("还原报文与封装头部字段不一致")
    return pkt, original


def peek_kind(data: bytes) -> int | None:
    """只读取 kind 字段（偏移 5），供接收端按格式分流；数据过短返回 None。"""
    if len(data) < HEADER_SIZE or data[:4] != MAGIC:
        return None
    return data[5]
