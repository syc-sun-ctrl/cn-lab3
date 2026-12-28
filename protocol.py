# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""客户端和服务端约定的 UDP 报文格式。只依赖 Python 标准库。"""

import json
import struct
from typing import NamedTuple

HOST = "127.0.0.1"
CHUNK = 1024
L1, L2 = 1, 2
META, DATA, ACK = 1, 2, 3

# ! 表示网络字节序。所有报文都使用同一个 18 字节首部。
# 标志  类型  模式  会话号  块号  载荷字节数
#  2     1     1      8      4       2
HEADER = struct.Struct("!2sBB8sIH")
INFO = struct.Struct("!QI")  # 文件大小占 8 字节，总块数占 4 字节
MAGIC = b"U3"


def log(event, **values):
    """每条日志独占一行，方便对照两端的块号和统计值。"""
    print(event, json.dumps(values, ensure_ascii=False), flush=True)


class Packet(NamedTuple):
    kind: int
    mode: int
    session: bytes
    seq: int
    payload: bytes = b""

    def encode(self):
        head = HEADER.pack(MAGIC, self.kind, self.mode, self.session,
                           self.seq, len(self.payload))
        return head + self.payload

    def ack(self):
        # ACK 没有数据，只原样带回模式、会话号和刚收到的块号。
        return Packet(ACK, self.mode, self.session, self.seq)


def decode(raw):
    """丢弃非本实验报文和长度不符的报文，避免把截断的数据写入文件。"""
    if len(raw) < HEADER.size:
        return None
    magic, kind, mode, session, seq, length = HEADER.unpack_from(raw)
    payload = raw[HEADER.size:]
    if magic != MAGIC or mode not in (L1, L2) or length != len(payload):
        return None
    if kind == META and seq == 0 and INFO.size < length <= INFO.size + 200:
        return Packet(kind, mode, session, seq, payload)
    if kind == DATA and seq > 0 and 0 < length <= CHUNK:
        return Packet(kind, mode, session, seq, payload)
    if kind == ACK and length == 0:
        return Packet(kind, mode, session, seq)
    return None


def check_name(name):
    # 只接受单个普通文件名，禁用绝对路径、目录跳转和 Windows 设备名。
    stem = name.partition(".")[0].rstrip().upper()
    forbidden = any(ord(c) < 32 or c in '<>:"/\\|?*' for c in name)
    device = stem in {"NUL", "AUX", "CON", "PRN", "CONIN$", "CONOUT$"}
    device |= (len(stem) == 4 and stem[:3] in {"COM", "LPT"}
               and stem[-1] in "0123456789¹²³")
    if (not name or name.endswith((" ", ".")) or forbidden or device
            or len(name.encode("utf-8")) > 200):
        raise ValueError("文件名不安全或过长（最多 200 个 UTF-8 字节）")


def block_count(size):
    return (size + CHUNK - 1) // CHUNK


class FileInfo(NamedTuple):
    size: int
    blocks: int
    name: str

    def encode(self):
        check_name(self.name)
        if self.blocks > 0xffffffff:
            raise ValueError("文件超过 4 字节块号能表示的范围")
        return INFO.pack(self.size, self.blocks) + self.name.encode("utf-8")

    @classmethod
    def parse(cls, payload):
        size, blocks = INFO.unpack_from(payload)
        name = payload[INFO.size:].decode("utf-8")
        check_name(name)
        if blocks != block_count(size):
            raise ValueError("文件大小与总块数不匹配")
        return cls(size, blocks, name)

    def block_size(self, seq):
        # DATA 从 1 起算，最后一块可能不足 1024 字节。
        if not 1 <= seq <= self.blocks:
            return 0
        return min(CHUNK, self.size - (seq - 1) * CHUNK)
