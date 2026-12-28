# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""用法：python udpclient.py test.txt --mode l2 --port 9000"""

import argparse
import hashlib
import os
from pathlib import Path
import secrets
import socket
import time

from protocol import (CHUNK, DATA, HOST, L1, L2, META, FileInfo, Packet,
                      block_count, decode, log)

TIMEOUT = 2.0
MAX_RETRIES = 30


def send_packet(sock, dest, packet):
    """返回本报文的重传次数。L2 在收到匹配的 ACK 前不会发送下一块。"""
    raw = packet.encode()
    expected = packet.ack()
    for attempt in range(MAX_RETRIES + 1):
        sock.sendto(raw, dest)
        log("SEND", seq=packet.seq, attempt=attempt + 1)
        if packet.mode == L1:
            # 不等 ACK。略微错开发包，减轻本机信道转发的瞬时压力。
            time.sleep(0.001)
            return 0

        # 一次发送只给 2 秒。旧 ACK 或错误来源的包不能延长等待时间。
        deadline = time.monotonic() + TIMEOUT
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            sock.settimeout(remaining)
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                break
            if addr == dest and decode(data) == expected:
                log("ACK", seq=packet.seq)
                return attempt
        log("TIMEOUT", seq=packet.seq, attempt=attempt + 1)
    raise TimeoutError(f"第 {packet.seq} 块重传 {MAX_RETRIES} 次仍未确认")


def transfer(path, mode, port):
    dest = (HOST, port)
    # 同一个文件传两次也有不同的会话号，迟到的 ACK 不会串到下一次。
    session = secrets.token_bytes(8)
    digest = hashlib.md5()
    with path.open("rb") as src, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        size = os.fstat(src.fileno()).st_size
        info = FileInfo(size, block_count(size), path.name)
        header = Packet(META, mode, session, 0, info.encode())
        start = time.perf_counter()
        retries = send_packet(sock, dest, header)
        meta_retries = retries
        acks = 0
        for seq in range(1, info.blocks + 1):
            data = src.read(CHUNK)
            if len(data) != info.block_size(seq):
                raise OSError("文件大小在传输期间发生变化")
            digest.update(data)
            retries += send_packet(sock, dest, Packet(DATA, mode, session, seq, data))
            if mode == L2:
                acks += 1
        elapsed = time.perf_counter() - start

    # blocks 和 acks 只统计文件数据。0 号报文的确认单列，重传数含 0 号。
    log("RESULT", blocks=info.blocks, acks=acks, retries=retries,
        seconds=round(elapsed, 6), md5=digest.hexdigest(), name=info.name,
        meta_acks=int(mode == L2), bytes=size, sent_data=info.blocks + retries - meta_retries)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="通过 UDP 信道发送普通文件、图片或压缩包")
    parser.add_argument("file", type=Path, help="待发送的文件")
    parser.add_argument("--mode", choices=("l1", "l2"), default="l2",
                        help="l1 直接发送，l2 等待确认并超时重传（默认）")
    parser.add_argument("--port", type=int, default=9000, help="信道监听端口")
    args = parser.parse_args()
    if not args.file.is_file() or not 1 <= args.port <= 65535:
        parser.error("请指定已有的普通文件和有效端口（1～65535）")
    try:
        transfer(args.file, L1 if args.mode == "l1" else L2, args.port)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"发送失败：{exc}\n")
