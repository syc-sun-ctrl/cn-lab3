# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""客户端和服务端约定的 UDP 报文格式。只依赖 Python 标准库。"""

# T1 的报文图在这个文件里实现，发送端和接收端都导入这里的定义。
# 每次 sendto 发一个完整的报文，一个 recvfrom 对应一个数据报。
# 从文件里读出的内容叫数据块，传输时要在它前面加一段报头。
# 收到后先看类型和块号，再决定后面的字节该放到哪里。
# 例如传 1025 字节，先发头块，然后发 1024 字节，最后发剩下的 1 字节。
# L2 在每一步都要等相应的 ACK，L1 则直接发下一块。
import json
import struct
from typing import NamedTuple

# 三份程序都跑在本机，统一用 IPv4 回环地址。
# CHUNK 是一块文件内容的上限，不包括报头。
# 普通数据报最多有 18 + 1024 = 1042 字节的 UDP 载荷。
HOST = "127.0.0.1"
CHUNK = 1024
# 模式和类型分别占一个字节，虽然数值相同，位置和含义不同。
# 模式说明发完要不要等确认，类型说明这次发的是文件信息、数据还是确认。
# 比如 mode=2、kind=1 表示需要等确认的头块。
L1, L2 = 1, 2
META, DATA, ACK = 1, 2, 3

# ! 表示网络字节序。所有报文都使用同一个 18 字节首部。
# 标志  类型  模式  会话号  块号  载荷字节数
#  2     1     1      8      4       2
# 按字节偏移看，0～1 是固定的 U3，2 是类型，3 是传输模式。
# 第 4～11 字节是会话号，同一文件的一次传输只用一个会话号。
# 第 12～15 字节是块号。I 表示 4 字节无符号整数。
# 第 16～17 字节是报头之后还有多少字节，H 表示 2 字节无符号整数。
# s 会原样保留字节串，所以会话号不用转成十进制字符串。
# 开头的 ! 指定大端顺序，也避免系统自动在字段之间插入空位。
HEADER = struct.Struct("!2sBB8sIH")
# 头块的载荷先放文件大小 Q，再放总块数 I，最后放文件名。
# 前两个字段共 12 字节，剩余部分全属于文件名，不需要另加分隔符。
# 例如文件名 a.txt 占 5 字节，头块的载荷长度就是 17。
INFO = struct.Struct("!QI")  # 文件大小占 8 字节，总块数占 4 字节
MAGIC = b"U3"


# 每行开头写事件名，后面用 JSON 写本次事件的字段。
# 这样能从 client.log 找到发送次数，也能从 server.log 数出真正写了几次。
# 布尔值会显示为 true 或 false，便于在日志中查找重复块。
# 立即刷出这一行，接收端结束前的最后几条记录也能及时保留。
def log(event, **values):
    """每条日志独占一行，方便对照两端的块号和统计值。"""
    print(event, json.dumps(values, ensure_ascii=False), flush=True)


# 一次调用需要的字段放在一起，构造方法的参数顺序与接收方一致。
# NamedTuple 的字段不可直接改动，重发时可以继续使用同一个报文。
# payload 用 bytes，既可以保存文本的原始字节，也能保存图片和压缩包。
# 省略 payload 时它为空，正好适用于 ACK。
class Packet(NamedTuple):
    kind: int
    mode: int
    session: bytes
    seq: int
    payload: bytes = b""

    def encode(self):
        # pack 将数字按约定宽度写进报头。
        # 比如 17 号块占四个字节 00 00 00 11，最后的 11 是十六进制。
        # 用实际读到的字节数填长度，最后一块不足 1024 也无需补零。
        head = HEADER.pack(MAGIC, self.kind, self.mode, self.session,
                           self.seq, len(self.payload))
        return head + self.payload

    # 如果收到 17 号数据块，应当回 ACK 17。
    # 头块也需要确认，所以 ACK 0 是合法的。
    # 客户端还要比对会话号，防止把上一次传输迟到的 ACK 当成这次的。
    def ack(self):
        # ACK 没有数据，只原样带回模式、会话号和刚收到的块号。
        return Packet(ACK, self.mode, self.session, self.seq)


# 这是客户端、服务器和信道共用的入口。
# 客户端和服务器遇到无法识别的报文会忽略它。
# 信道还要支持 T0 的 hello，所以解析失败时仍可按原始字节转发。
def decode(raw):
    """丢弃非本实验报文和长度不符的报文，避免把截断的数据写入文件。"""
    # 先确认 18 字节的报头在不在，避免 unpack_from 读到一半报错。
    # 只拆报头，后面的字节先原样留下，不能对整包做文本解码。
    if len(raw) < HEADER.size:
        return None
    magic, kind, mode, session, seq, length = HEADER.unpack_from(raw)
    payload = raw[HEADER.size:]
    # 固定标志用来区分本实验和其他程序发来的数据。
    # 报头上写的长度应与实际剩余的长度一致。
    # 例如声称还有 1024 字节，实际只剩 800，就不能把它当成有效数据块。
    if magic != MAGIC or mode not in (L1, L2) or length != len(payload):
        return None
    # 头块固定编号 0，除了大小和块数，至少还得有一个文件名字节。
    # 这里先检查总长度，文件名内容和块数留给 FileInfo.parse 核对。
    if kind == META and seq == 0 and INFO.size < length <= INFO.size + 200:
        return Packet(kind, mode, session, seq, payload)
    # 第一块数据编号为 1。没有内容的文件只需要发头块。
    # 这里检查通用上限，接收端再按文件大小核对这一块应有的精确长度。
    if kind == DATA and seq > 0 and 0 < length <= CHUNK:
        return Packet(kind, mode, session, seq, payload)
    # 确认的会话号和块号都已经在报头里，无须再带文件数据。
    # 以上三种都没匹配上，就返回 None，调用方不把它计入进度。
    if kind == ACK and length == 0:
        return Packet(kind, mode, session, seq)
    return None


# 保存目录由接收端指定，发送端只负责提供文件本身的名字。
# 比如发送 D 盘的 note.txt，头块只应当出现 note.txt。
# 发送前和接收后都检查一次，防止客户端与服务器使用不同的规则。
def check_name(name):
    # 只接受单个普通文件名，禁用绝对路径、目录跳转和 Windows 设备名。
    # Windows 会把某些名字当成设备，即使后面加了扩展名也一样。
    # 取第一个点之前的部分来检查，大小写差异不会影响结果。
    stem = name.partition(".")[0].rstrip().upper()
    # 排除路径分隔符和控制字符。
    # 同时排除冒号等 Windows 文件名不能使用的符号。
    forbidden = any(ord(c) < 32 or c in '<>:"/\\|?*' for c in name)
    device = stem in {"NUL", "AUX", "CON", "PRN", "CONIN$", "CONOUT$"}
    device |= (len(stem) == 4 and stem[:3] in {"COM", "LPT"}
               and stem[-1] in "0123456789¹²³")
    # 按 UTF-8 编码后的字节数判断上限，中文文件名的字符数和字节数不同。
    # 末尾的空格和点在 Windows 上容易引起重名，保存前直接拒绝。
    if (not name or name.endswith((" ", ".")) or forbidden or device
            or len(name.encode("utf-8")) > 200):
        raise ValueError("文件名不安全或过长（最多 200 个 UTF-8 字节）")


# 按 1024 向上取整，余下的几个字节也单独算一块。
# 加 1023 后做整数除法，刚好整除时不会多出一块。
# 0 字节得到 0，1024 字节得到 1，1025 字节得到 2。
def block_count(size):
    return (size + CHUNK - 1) // CHUNK


# 头块单独保存文件信息，不把文件名写到收到的文件内容里。
# 其中 size 是原始文件的字节数，blocks 只统计数据块。
# 这两个值让服务器在收到最后一块时能确定文件已经收齐。
class FileInfo(NamedTuple):
    size: int
    blocks: int
    name: str

    def encode(self):
        check_name(self.name)
        # 4 字节能表示的最大无符号数是 2 的 32 次方减 1。
        # 块号和总块数都要放得下，不能等传到中途才发现编号过大。
        if self.blocks > 0xffffffff:
            raise ValueError("文件超过 4 字节块号能表示的范围")
        # 文件名可能包含中文，约定两端都用 UTF-8。
        # 数值字段放在前面，变长文件名直接拼在末尾。
        return INFO.pack(self.size, self.blocks) + self.name.encode("utf-8")

    # 接收端只有头块的载荷，先从中取出大小和块数，再生成 FileInfo。
    # 这里只对文件名解码，后面收到的 DATA 不会经过这个步骤。
    @classmethod
    def parse(cls, payload):
        size, blocks = INFO.unpack_from(payload)
        name = payload[INFO.size:].decode("utf-8")
        check_name(name)
        # 用文件大小反算一次，如果和发送方声明的总块数不同，就不能判定何时收完。
        # 例如文件为 1025 字节，声明只有一块就会丢掉最后那个字节。
        if blocks != block_count(size):
            raise ValueError("文件大小与总块数不匹配")
        return cls(size, blocks, name)

    # 块号从 1 开始，所以第 n 块前面已经有 n−1 个完整数据块。
    # 用总大小减去前面的字节，得到从这块开始还剩下多少。
    # 剩余量大于 1024 时只取 1024，否则剩多少就取多少。
    # 比如 30,423 字节的图片，前 29 块共 29,696 字节，末块为 727 字节。
    # 越界块返回 0，合法 DATA 至少有一个字节，所以不会误写到文件里。
    def block_size(self, seq):
        # DATA 从 1 起算，最后一块可能不足 1024 字节。
        if not 1 <= seq <= self.blocks:
            return 0
        return min(CHUNK, self.size - (seq - 1) * CHUNK)
