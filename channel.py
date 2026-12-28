# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""本机 UDP 信道模拟器。先启动服务器，再启动本程序，最后启动客户端。"""

import argparse
import random
import socket
import threading
from pathlib import Path

from protocol import ACK, DATA, HOST, META, decode

# 实验设置也可在命令行覆盖，例如 python channel.py --loss 0.05
PORT = 9000           # 客户端把数据报发到这个端口
SERVER_PORT = 9001    # 真正的接收端口
LOSS = 0.0            # 丢包概率
DELAY = 0             # 固定时延，单位为毫秒
REORDER = 0.0         # 额外延迟 30～120 ms 的概率
DUP = 0.0             # 先立即多发一份的概率
SEED_FILE = Path(__file__).with_name("seed.txt")  # 本地实验用学号作随机种子


def options():
    parser = argparse.ArgumentParser(description="单个客户端与服务器间的双向 UDP 信道")
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--server-port", type=int, default=SERVER_PORT)
    parser.add_argument("--loss", type=float, default=LOSS)
    parser.add_argument("--delay", type=float, default=DELAY, help="固定时延（毫秒）")
    parser.add_argument("--reorder", type=float, default=REORDER)
    parser.add_argument("--dup", type=float, default=DUP)
    parser.add_argument("--seed", type=int, help="默认读取旁边的 seed.txt，文件不存在时用 0")
    parser.add_argument("--drop-ack-once", type=int, help="附加测试，仅丢一次指定块号的 ACK")
    args = parser.parse_args()
    if args.seed is None:
        try:
            args.seed = int(SEED_FILE.read_text(encoding="utf-8-sig").strip())
        except FileNotFoundError:
            args.seed = 0
        except ValueError:
            parser.error("seed.txt 应为一个整数")
    if not all(0 <= p <= 1 for p in (args.loss, args.reorder, args.dup)):
        parser.error("丢包、乱序及重复概率均应在 0 到 1 之间")
    if not 0 <= args.delay < float("inf"):
        parser.error("时延应为非负有限数")
    if not (1 <= args.port <= 65535 and 1 <= args.server_port <= 65535
            and args.port != args.server_port):
        parser.error("信道和服务器应使用两个不同的有效端口")
    if args.drop_ack_once is not None and not 0 <= args.drop_ack_once <= 0xffffffff:
        parser.error("ACK 块号应为 0 至 4294967295 之间的整数")
    return args


def run(cfg):
    rng = random.Random(cfg.seed)
    client = None
    server = (HOST, cfg.server_port)
    forced_seq = cfg.drop_ack_once
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((HOST, cfg.port))
        print(f"READY channel host={HOST} port={cfg.port} server_port={cfg.server_port} "
              f"loss={cfg.loss} delay={cfg.delay} reorder={cfg.reorder} dup={cfg.dup} "
              f"seed={cfg.seed} drop_ack_once={forced_seq}", flush=True)
        while True:
            try:
                raw, source = sock.recvfrom(65535)
            except ConnectionResetError:
                # Windows 在对端端口未监听时可能报告上一次发送失败。
                print("UNREACHABLE 检查对端是否已启动", flush=True)
                continue

            # 和讲义一样，一次启动固定服务一个客户端。换客户端时须重启信道。
            if client is None and source != server:
                client = source
                print(f"CLIENT {client}", flush=True)
            if source == client:
                dest = server
            elif source == server and client is not None:
                dest = client
            else:
                print(f"IGNORE {source}", flush=True)
                continue

            # 解码只用于日志和定点测试。普通的 hello 回声包也按原始字节转发。
            pkt = decode(raw)
            label = f"RAW bytes={len(raw)}"
            if pkt is not None:
                kind = {META: "META", DATA: "DATA", ACK: "ACK"}[pkt.kind]
                label = f"{kind} seq={pkt.seq}"

            # 两个方向共用同一个随机数序列。先判断丢包，再判断重复，最后判断时延。
            if rng.random() < cfg.loss:
                print("DROP random", label, flush=True)
                continue
            if (source == server and pkt is not None and pkt.kind == ACK
                    and pkt.seq == forced_seq):
                print("DROP forced", label, flush=True)
                forced_seq = None
                continue
            if rng.random() < cfg.dup:
                sock.sendto(raw, dest)
                print("DUP", label, flush=True)
            wait = cfg.delay / 1000
            if rng.random() < cfg.reorder:
                wait += rng.uniform(0.03, 0.12)
            if wait > 0:
                print(f"HOLD {label} wait_ms={wait * 1000:.3f}", flush=True)
                # 定时器单独等待，主循环可以继续收发其他包，后发的包才可能先到。
                timer = threading.Timer(wait, sock.sendto, args=(raw, dest))
                timer.daemon = True
                timer.start()
            else:
                sock.sendto(raw, dest)


if __name__ == "__main__":
    try:
        run(options())
    except KeyboardInterrupt:
        print("信道已停止。", flush=True)
