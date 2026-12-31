# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""客户端和服务端约定的 UDP 报文格式。只依赖 Python 标准库。"""

# T1  传一个 1025 字节的文件
# 块号    类型    报头后面的内容
#  0      META    文件大小、块数 2、文件名
#  1      DATA    前 1024 字节
#  2      DATA    剩的 1 字节
# L2 对应回 ACK 0、ACK 1、ACK 2。
import json
import struct
from typing import NamedTuple

# 三个程序都在本机跑。
# 每块 1024 字节，报头另外算。
# 满的一块交给 sendto 时是 1042 字节。
HOST = "127.0.0.1"
CHUNK = 1024
# mode 决定等不等 ACK。
# kind 区分头块、文件内容和确认。
# 比如 L2 的头块是 mode=2，kind=1。
L1, L2 = 1, 2
META, DATA, ACK = 1, 2, 3

# 报头共 18 字节，! 用网络字节序。
# 偏移     格式    含义
#  0～1     2s     固定为 U3
#  2        B      类型
#  3        B      模式
#  4～11    8s     本次传输的会话号
# 12～15    I      块号，从 0 开始
# 16～17    H      报头后面有几个字节
# 18 起才是这块的实际内容。
HEADER = struct.Struct("!2sBB8sIH")
# 头块先放两个数，后面跟文件名。
# 文件名直接读到报文末尾，不另设分隔符。
# 如 a.txt 占 5 字节，头块内容长 8 + 4 + 5 = 17。
INFO = struct.Struct("!QI")  # 文件大小占 8 字节，总块数占 4 字节
MAGIC = b"U3"


# 日志里一行记一次收发。
# client.log 数 SEND，看发了几次。
# server.log 看 DATA 的 written，只有 true 才算写了。
# flush 是为了停掉 server 后最后几行还在。
def log(event, **values):
    """每条日志独占一行，方便对照两端的块号和统计值。"""
    print(event, json.dumps(values, ensure_ascii=False), flush=True)


# 三种报文共用同一份报头。
# 同一轮重发沿用原来的 session 和 seq。
# payload 留作 bytes，图片也能直接传。
# 不传 payload 时默认是空的，刚好用于 ACK。
class Packet(NamedTuple):
    kind: int
    mode: int
    session: bytes
    seq: int
    payload: bytes = b""

    def encode(self):
        # pack 按上面的宽度把各项拼起来。
        # 例如块号 17 写成十六进制是 00 00 00 11。
        # 末块有多长就填多长，不补零。
        head = HEADER.pack(MAGIC, self.kind, self.mode, self.session,
                           self.seq, len(self.payload))
        return head + self.payload

    # 收到 DATA 17 就回 ACK 17。
    # 0 号头块也有 ACK。
    # 相同块号可能来自上一轮，回包要带上原会话号。
    def ack(self):
        # 只有报头，不把文件内容再发回去。
        return Packet(ACK, self.mode, self.session, self.seq)


# client 和 server 都在这里拆包。
# 拆不出来就返回 None。
# T0 的 hello 没有报头，信道照样转发。
def decode(raw):
    """丢弃非本实验报文和长度不符的报文，避免把截断的数据写入文件。"""
    # 连 18 字节都没收全，不能 unpack。
    # 报头以后的部分原样切下来。
    if len(raw) < HEADER.size:
        return None
    magic, kind, mode, session, seq, length = HEADER.unpack_from(raw)
    payload = raw[HEADER.size:]
    # 先认 U3，再检查模式和长度。
    # 1024 字节的块连报头应有 1042 字节。
    # 如果只收到 800 字节，不能把它当末块写。
    if magic != MAGIC or mode not in (L1, L2) or length != len(payload):
        return None
    # META 只能是 0 号。
    # 固定部分占 12 字节，文件名还要 1～200 字节。
    if kind == META and seq == 0 and INFO.size < length <= INFO.size + 200:
        return Packet(kind, mode, session, seq, payload)
    # DATA 从第 1 块开始，长度 1～1024。
    # 空文件只有 META，没有 DATA。
    if kind == DATA and seq > 0 and 0 < length <= CHUNK:
        return Packet(kind, mode, session, seq, payload)
    # ACK 的块号已经放在报头。
    # 如果后面还带着数据就不收。
    if kind == ACK and length == 0:
        return Packet(kind, mode, session, seq)
    return None


# 只传文件名，目录由接收端自己定。
# 比如收到的是 note.txt，保存到本地 received 下面。
# 发送前和收头块时各查一遍。
def check_name(name):
    # Windows 有保留的设备名。
    # 比如 CON.txt 加了扩展名也不能用。
    # 所以只取第一个点前面的部分，统一转成大写来对。
    stem = name.partition(".")[0].rstrip().upper()
    # 文件名里不能有目录分隔符。
    # 控制字符、盘符中的冒号也要排除。
    forbidden = any(ord(c) < 32 or c in '<>:"/\\|?*' for c in name)
    device = stem in {"NUL", "AUX", "CON", "PRN", "CONIN$", "CONOUT$"}
    device |= (len(stem) == 4 and stem[:3] in {"COM", "LPT"}
               and stem[-1] in "0123456789¹²³")
    # 中文文件名要按 UTF-8 的字节数算长度。
    # 末尾的空格和点在 Windows 下容易引起重名。
    if (not name or name.endswith((" ", ".")) or forbidden or device
            or len(name.encode("utf-8")) > 200):
        raise ValueError("文件名不安全或过长（最多 200 个 UTF-8 字节）")


# 余下一个字节也要单独发一块。
# 文件大小    0   1   1024   1025
# 数据块数    0   1      1      2
def block_count(size):
    return (size + CHUNK - 1) // CHUNK


# FileInfo 只存头块里的三项。
# size 用字节，blocks 不算头块。
# server 靠它们判断文件什么时候写完。
class FileInfo(NamedTuple):
    size: int
    blocks: int
    name: str

    def encode(self):
        check_name(self.name)
        # 总块数和块号都只占 4 字节。
        # 最多表示 2 的 32 次方减 1。
        if self.blocks > 0xffffffff:
            raise ValueError("文件超过 4 字节块号能表示的范围")
        # 前面 12 字节留给大小和块数。
        # 文件名转为 UTF-8，接在最后。
        return INFO.pack(self.size, self.blocks) + self.name.encode("utf-8")

    # 收头块时按发送顺序拆。
    # 只有文件名要解码，DATA 里的字节不动。
    @classmethod
    def parse(cls, payload):
        size, blocks = INFO.unpack_from(payload)
        name = payload[INFO.size:].decode("utf-8")
        check_name(name)
        # 按收到的大小再算一遍块数。
        # 比如 1025 字节填了 1 块，最后的 1 字节就没地方写了。
        if blocks != block_count(size):
            raise ValueError("文件大小与总块数不匹配")
        return cls(size, blocks, name)

    # 第 n 块前面已有 n−1 个整块。
    # 拿 grid.png 算一下末块大小。
    # 文件大小 30423 字节
    # 前 29 块 29 × 1024 = 29696 字节
    # 第 30 块 30423 − 29696 = 727 字节
    def block_size(self, seq):
        # 块号越界返回 0，正常数据块至少有 1 字节。
        if not 1 <= seq <= self.blocks:
            return 0
        return min(CHUNK, self.size - (seq - 1) * CHUNK)
