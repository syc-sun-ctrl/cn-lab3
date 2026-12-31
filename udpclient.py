# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""用法：python udpclient.py test.txt --mode l2 --port 9000"""

# 先开 udpserver，再开 channel，最后发文件。
# L1 发完一块就发下一块。
# L2 收到这一块的 ACK 才往下发。
import argparse
import hashlib
import os
from pathlib import Path
import secrets
import socket
import time

# 两端按 protocol.py 里的格式拆包、组包。
# CHUNK 只算文件内容。
# 一整块加上报头有 1024 + 18 = 1042 字节。
from protocol import (CHUNK, DATA, HOST, L1, L2, META, FileInfo, Packet,
                      block_count, decode, log)

# 每次等 2 秒。
# 第一次发送不算重传。
# 同一块最多发 1 + 30 次。
TIMEOUT = 2.0
MAX_RETRIES = 30


# 头块和数据块共用这个函数。
# L2 要先等到 ACK 0，才能发 DATA 1。
def send_packet(sock, dest, packet):
    """返回本报文的重传次数。L2 在收到匹配的 ACK 前不会发送下一块。"""
    # 重发时直接用原来的字节串。
    # 块号和会话号都不变。
    raw = packet.encode()
    # 拿当前包生成一份 ACK 作对照。
    # 发了第 8 块，迟到的 ACK 7 不算。
    expected = packet.ack()
    # attempt 从 0 开始，日志里从 1 开始。
    # 日志里的 attempt=2 就是第一次重传。
    for attempt in range(MAX_RETRIES + 1):
        # SEND 只记本机发了几次。
        # 信道丢掉的包也算在内。
        sock.sendto(raw, dest)
        log("SEND", seq=packet.seq, attempt=attempt + 1)
        if packet.mode == L1:
            # L1 连续发得太快，本机可能来不及收。
            # 每块间隔约 1 ms，不等回包。
            time.sleep(0.001)
            # 是否收齐要看 server.log。
            return 0

        # 每次发出后只算一次截止时间。
        # 用 monotonic 计时，调系统时间也不影响。
        # 中途收到旧 ACK 不重新计时。
        deadline = time.monotonic() + TIMEOUT
        while True:
            # 比如等了 1.8 秒才来一个旧包，
            # 下一次最多再等 0.2 秒。
            remaining = deadline - time.monotonic()
            # 一直有无关的包也不能一直等。
            if remaining <= 0:
                break
            # 只等剩下的这段时间，单位是秒。
            sock.settimeout(remaining)
            try:
                # 一次取一个 UDP 包。
                # addr 留着核对回包来源。
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                # 退出内层循环，外层重发原块。
                break
            # ACK 要从信道的端口回来。
            # 类型、模式、会话号和块号都得对。
            if addr == dest and decode(data) == expected:
                log("ACK", seq=packet.seq)
                # 收到一次就返回，多余的 ACK 不计数。
                return attempt
        # 超时原因要跟 channel.log 对着看。
        # DROP random DATA seq=42   第 42 块没到。
        # DROP random ACK seq=42    块到了，确认没回来。
        log("TIMEOUT", seq=packet.seq, attempt=attempt + 1)
    # 最后一次仍然超时，停在当前块。
    raise TimeoutError(f"第 {packet.seq} 块重传 {MAX_RETRIES} 次仍未确认")


def transfer(path, mode, port):
    # client → 9000 → 9001
    # 直接发给 9001 会绕过信道。
    dest = (HOST, port)
    # 一次传输只生成一个会话号。
    # 再传同名文件也要换一个，免得旧 ACK 串进来。
    session = secrets.token_bytes(8)
    # MD5 只算原文件内容。
    # 头块、报头都不算。
    digest = hashlib.md5()
    # 按字节读，文本里的换行也原样保留。
    # 图片和 ZIP 走同一段代码。
    # 一直用这个 socket，源端口就不会变。
    with path.open("rb") as src, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        # 取已打开文件的字节数。
        # 中文文本的字数和字节数可能差很多。
        size = os.fstat(src.fileno()).st_size
        # 1024 字节分 1 块，1025 字节分 2 块。
        # 只发文件名，目录由 server 决定。
        info = FileInfo(size, block_count(size), path.name)
        # 0 号块发文件信息。
        # 总块数已知，末尾不用再发空块。
        header = Packet(META, mode, session, 0, info.encode())
        # 从发头块开始计时，等 ACK 的时间也算。
        start = time.perf_counter()
        retries = send_packet(sock, dest, header)
        # 最后统计 DATA 次数时要扣掉头块重传。
        meta_retries = retries
        # ACK 0 单独算。
        acks = 0
        # 数据块号从 1 到 N。空文件跳过这个循环。
        for seq in range(1, info.blocks + 1):
            # 一次最多读 1024 字节。
            data = src.read(CHUNK)
            # 末块可以短，但长度得对。
            # 比如 grid.png 最后一块只剩 727 字节。
            if len(data) != info.block_size(seq):
                raise OSError("文件大小在传输期间发生变化")
            # 重试都在 send_packet 里面。
            # 第 42 块发了 3 次，MD5 也只算 1 次。
            digest.update(data)
            retries += send_packet(sock, dest, Packet(DATA, mode, session, seq, data))
            # L2 能走到这里，当前块就确认了。
            # 每块只加 1 次。
            if mode == L2:
                acks += 1
        # L1 发完就停表，还有包可能在路上。
        # L2 收到最后一个 ACK 才停表。
        elapsed = time.perf_counter() - start

    # 例如 50 块，只丢一次 ACK 50。
    # blocks=50     文件仍是 50 块
    # sent_data=51  最后一块多发了一次
    # acks=50       只统计数据块的有效确认
    # meta_acks=1   头块的确认
    # 文件是否一致，和 server 的 SAVED 记录比 MD5。
    log("RESULT", blocks=info.blocks, acks=acks, retries=retries,
        seconds=round(elapsed, 6), md5=digest.hexdigest(), name=info.name,
        meta_acks=int(mode == L2), bytes=size, sent_data=info.blocks + retries - meta_retries)


# 同一个文件换模式再跑时要重开信道。
# 它还记着上一个客户端的端口。
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="通过 UDP 信道发送普通文件、图片或压缩包")
    # 一次传一个文件，目录先压成 ZIP。
    parser.add_argument("file", type=Path, help="待发送的文件")
    # 小写的 l1、l2 对应报头里的 1、2。
    parser.add_argument("--mode", choices=("l1", "l2"), default="l2",
                        help="l1 直接发送，l2 等待确认并超时重传（默认）")
    # 端口要跟 channel.py 的 listen_port 一样。
    parser.add_argument("--port", type=int, default=9000, help="信道监听端口")
    args = parser.parse_args()
    # 文件或端口有误时不发包。
    if not args.file.is_file() or not 1 <= args.port <= 65535:
        parser.error("请指定已有的普通文件和有效端口（1～65535）")
    try:
        transfer(args.file, L1 if args.mode == "l1" else L2, args.port)
    # 文件打不开、报文有误或重传超限都到这里。
    # 返回 1，run_lab.py 就能发现这次失败。
    except (OSError, ValueError) as exc:
        parser.exit(1, f"发送失败：{exc}\n")
