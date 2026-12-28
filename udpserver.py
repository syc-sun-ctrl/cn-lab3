# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""用法：python udpserver.py --out received --port 9001，按 Ctrl+C 退出。"""

import argparse
import hashlib
import os
from pathlib import Path
import socket
import tempfile
import time

from protocol import DATA, HOST, L1, L2, META, FileInfo, decode, log

# 保留完成记录的时间要长于客户端连续重试的总时长（30 × 2 秒）。
IDLE_LIMIT = 120


def publish(temp, name):
    """同目录内发布已写完的文件。若名字已用，在扩展名前加 (1)、(2)……"""
    original = temp.with_name(name)
    index = 0
    while True:
        target = original
        if index:
            target = original.with_name(f"{original.stem} ({index}){original.suffix}")
        try:
            if os.name == "nt":
                # Windows 的 rename 在目标已存在时会报 FileExistsError。
                temp.rename(target)
            else:
                # Unix 上 rename 可能覆盖目标，改用不覆盖已有文件的硬链接。
                os.link(temp, target)
                temp.unlink()
            return target
        except FileExistsError:
            index += 1


class Transfer:
    """保存一次传输的进度。收到重发的 META 时，不能重新打开或清空文件。"""

    def __init__(self, out, mode, info):
        self.mode = mode
        self.info = info
        self.count = 0
        self.last_seen = time.monotonic()
        self.digest = hashlib.md5()
        self.stream = tempfile.NamedTemporaryFile(dir=out, suffix=".part", delete=False)
        self.temp = Path(self.stream.name)
        self.done = False

    def save(self):
        self.stream.close()
        target = publish(self.temp, self.info.name)
        self.done = True
        log("SAVED", name=target.name, md5=self.digest.hexdigest(), blocks=self.count,
            bytes=target.stat().st_size)

    def close(self):
        if not self.done:
            self.stream.close()
            self.temp.unlink(missing_ok=True)

    def receive(self, packet):
        """返回是否需要发 ACK。只给已写入的块发 ACK，乱序超前块不确认。"""
        seq = packet.seq
        valid = self.info.block_size(seq) == len(packet.payload)
        # L1 按到达顺序写，不去重。L2 只接受下一块，重复块跳过写入。
        written = valid and not self.done and (self.mode == L1 or seq == self.count + 1)
        if written:
            self.stream.write(packet.payload)
            self.digest.update(packet.payload)
            self.count += 1
        log("DATA", seq=seq, written=written)
        if written and self.count == self.info.blocks:
            # 先关闭文件并改名，再确认最后一块。出错时不会误报成功。
            self.save()
        # 计数在文件完成后保留。即使末块 ACK 丢失，也能再次确认同一块。
        return self.mode == L2 and valid and seq <= self.count


def handle(sock, out, sessions, packet, addr):
    key = (addr, packet.session)
    state = sessions.get(key)
    if packet.kind == META:
        info = FileInfo.parse(packet.payload)
        if state is None:
            state = sessions[key] = Transfer(out, packet.mode, info)
            log("META", name=info.name, bytes=info.size, blocks=info.blocks)
            if info.blocks == 0:
                state.save()  # 空文件没有 DATA，元数据一到就能完成。
        elif state.info != info or state.mode != packet.mode:
            return
        send_ack = state.mode == L2
    elif packet.kind == DATA:
        if state is None or state.mode != packet.mode:
            log("DATA", seq=packet.seq, written=False, reason="no matching META")
            return
        send_ack = state.receive(packet)
    else:
        return

    state.last_seen = time.monotonic()
    if send_ack:
        # 回复到信道的来源地址，让 ACK 也经过模拟信道。
        sock.sendto(packet.ack().encode(), addr)


def serve(out, port):
    out.mkdir(parents=True, exist_ok=True)
    sessions = {}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((HOST, port))
        sock.settimeout(1)
        log("READY", host=HOST, port=port)
        try:
            while True:
                now = time.monotonic()
                for key, state in list(sessions.items()):
                    if now - state.last_seen > IDLE_LIMIT:
                        sessions.pop(key).close()
                try:
                    raw, addr = sock.recvfrom(65535)
                except socket.timeout:
                    continue
                packet = decode(raw)
                if packet is None:
                    continue
                try:
                    handle(sock, out, sessions, packet, addr)
                except ValueError as exc:
                    log("REJECT", error=str(exc))
                except OSError as exc:
                    # 磁盘写入失败后不再使用可能不完整的进度。
                    key = (addr, packet.session)
                    if key in sessions:
                        sessions.pop(key).close()
                    log("ERROR", error=str(exc))
        finally:
            for state in sessions.values():
                state.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="接收发往本机的 UDP 文件")
    parser.add_argument("--out", type=Path, default=Path("received"), help="保存目录")
    parser.add_argument("--port", type=int, default=9001, help="接收端口")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("端口应为 1～65535")
    try:
        serve(args.out, args.port)
    except KeyboardInterrupt:
        print("服务器已停止。", flush=True)
