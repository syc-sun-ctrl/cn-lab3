# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""本机 UDP 信道模拟器。先启动服务器，再启动本程序，最后启动客户端。"""

import argparse
import random
import socket
import threading
from pathlib import Path

from protocol import ACK, DATA, HOST, META, decode

# 按讲义附录改的信道。改完下面的值要重开 channel.py。
# 手动测试      loss     reorder
# T0、T2、T3    0        0
# T4 丢包       0.05     0
# T4 乱序       0        0.2
# T4 两项都开   0.05     0.2
loss = 0.0            # 丢包概率，0.05 表示每个包有 5% 的机会丢掉
delay = 0             # 给每个正常转发的包增加的毫秒数
reorder = 0.0         # 选中的包额外延迟 30～120 毫秒
dup = 0.0             # 选中的包先多发一份
seed = 0              # 实验时填学号
listen_port = 9000    # client 把数据报发往这个端口
server_port = 9001    # server 在这里等信道转发

# run_lab.py 单独取这两个值跑 T4。
# 每组重开信道，T3 仍然按不丢包来测。
T4_LOSS = 0.05
T4_REORDER = 0.2

# 提交包在上面填学号，公开版留 0。
# 自己跑公开版时可以把学号放在 seed.txt，Git 会忽略它。
SEED_FILE = Path(__file__).with_name("seed.txt")


def default_seed():
    # 没传 --seed 时，先找文件开头的 seed。
    # 上面写了非零种子就直接用。
    # 还是 0 的话，看同目录有没有 seed.txt。
    if seed != 0 or not SEED_FILE.is_file():
        return seed
    # utf-8-sig 兼容记事本保存的 BOM。
    # strip 去掉数字后面多的换行。
    return int(SEED_FILE.read_text(encoding="utf-8-sig").strip())


# 只改一次参数也可以直接在命令里写。
# python channel.py --loss 0.05
# python channel.py --reorder 0.2
# 下次直接运行 python channel.py 就恢复开头的设置。
def options():
    parser = argparse.ArgumentParser(description="单个客户端与服务器间的双向 UDP 信道")
    # --port 是信道收包的端口，和 client 的目标一致。
    # --server-port 是转发的目标，和 server 绑定的端口一致。
    # client 自己的端口由系统分配。
    parser.add_argument("--port", type=int, default=listen_port)
    parser.add_argument("--server-port", type=int, default=server_port)
    # loss、dup、reorder 都填概率。
    # delay 填毫秒，对正常转发的包都生效。
    # reorder 只把抽中的那几个包往后推。
    parser.add_argument("--loss", type=float, default=loss)
    parser.add_argument("--delay", type=float, default=delay, help="固定时延（毫秒）")
    parser.add_argument("--reorder", type=float, default=reorder)
    parser.add_argument("--dup", type=float, default=dup)
    # --seed 可以临时换种子。
    # --drop-ack-once 50 专门丢一次第 50 块的 ACK。
    # 做这组对照时，随机丢包率留为 0。
    parser.add_argument("--seed", type=int, help="覆盖文件开头的随机种子")
    parser.add_argument("--drop-ack-once", type=int, help="附加测试，仅丢一次指定块号的 ACK")
    args = parser.parse_args()
    # 不传参数才读默认值。
    # 命令写了 --seed 0 就得用 0。
    if args.seed is None:
        try:
            args.seed = default_seed()
        except (ValueError, OSError) as exc:
            parser.error(f"请检查 seed.txt 中的整数种子（{exc}）")
    # 5% 写作 0.05。
    # 填成 5 会把每个包都丢掉。
    if not all(0 <= p <= 1 for p in (args.loss, args.reorder, args.dup)):
        parser.error("丢包、乱序及重复概率均应在 0 到 1 之间")
    # 延迟不能是负数。
    # 定时器也不能一直等到无穷大。
    if not 0 <= args.delay < float("inf"):
        parser.error("时延应为非负有限数")
    # 信道和接收端在本机，端口不能相同。
    # 端口 0 会临时分配，client 就不知道往哪发了。
    if not (1 <= args.port <= 65535 and 1 <= args.server_port <= 65535
            and args.port != args.server_port):
        parser.error("信道和服务器应使用两个不同的有效端口")
    # 块号是 4 字节无符号数。
    # 填 0 可以试一下丢头块的 ACK。
    if args.drop_ack_once is not None and not 0 <= args.drop_ack_once <= 0xffffffff:
        parser.error("ACK 块号应为 0 至 4294967295 之间的整数")
    return args


# 先开 server，再开信道，最后开 client。
# 本机端口对应关系
# 发文件  client → 9000 → 9001
# 回 ACK  client ← 9000 ← 9001
# 同一个 socket 收包也发包。
# T0 的 hello 走的也是这条路。
def run(cfg):
    # 随机数生成器只建一次。
    # 同一组参数和收包顺序，用同一个 seed 能复现丢包位置。
    # L1 只传文件，L2 还有回来的 ACK。
    # 两边都会用掉随机数，所以 L1 和 L2 不一定丢同一块。
    rng = random.Random(cfg.seed)
    # server 地址已经定好了。
    # client 的 IP 和端口要等第一个包过来才知道。
    client = None
    server = (HOST, cfg.server_port)
    # 普通测试时为 None。
    # 指定了块号也只拦第一份对应的 ACK。
    forced_seq = cfg.drop_ack_once
    # UDP 绑定本机的 9000。
    # client 发数据和 server 回 ACK 都走这个端口。
    # 退出 with 就能释放端口，下一组继续用。
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((HOST, cfg.port))
        # 绑好端口再打印 READY。
        # run_lab.py 看到这行才启动 client。
        # 日志首行能查到本轮实际用的种子和几个开关。
        print(f"READY channel host={HOST} port={cfg.port} server_port={cfg.server_port} "
              f"loss={cfg.loss} delay={cfg.delay} reorder={cfg.reorder} dup={cfg.dup} "
              f"seed={cfg.seed} drop_ack_once={forced_seq}", flush=True)
        while True:
            try:
                # raw 是收到的整个 UDP 数据报内容。
                # source 是发包的 IP 和端口。
                # 缓冲区开大些，免得尾部被截掉。
                raw, source = sock.recvfrom(65535)
            # Windows 下，上一包发往没开的端口时，
            # 可能到下一次 recvfrom 才收到端口不可达的错误。
            except ConnectionResetError:
                # 单独记成 UNREACHABLE，和模拟丢包分开看。
                print("UNREACHABLE 检查对端是否已启动", flush=True)
                continue

            # 先记地址，后判断丢不丢。
            # 这样头块丢了，重发时还能认出原来的 client。
            # 一轮只记一个 client。
            # 重开 client 会换临时端口，信道也得一起重开。
            if client is None and source != server:
                client = source
                print(f"CLIENT {client}", flush=True)
            # 从 client 来的转给 server。
            # 从 server 来的原路返回。
            # 其他地址来的包记成 IGNORE。
            if source == client:
                dest = server
            elif source == server and client is not None:
                dest = client
            else:
                print(f"IGNORE {source}", flush=True)
                continue

            # 看报头只为了记日志和单独丢 ACK。转发仍用 raw。
            # META 0 是头块，DATA 1 是第一块文件内容。
            # 回包 ACK 1 对应的也是第一块。
            # T0 没报头，hello 记成 RAW bytes=5。
            pkt = decode(raw)
            label = f"RAW bytes={len(raw)}"
            if pkt is not None:
                kind = {META: "META", DATA: "DATA", ACK: "ACK"}[pkt.kind]
                label = f"{kind} seq={pkt.seq}"

            # 先判丢包。
            # random() 取值在 0 到 1 之间，不含 1。
            # 小于 0.05 就丢，所以每包有 5% 的概率丢掉。
            # 连续发 100 个也不一定刚好丢 5 个。
            # 一旦丢了就继续收下一包，不再复制或延迟。
            if rng.random() < cfg.loss:
                print("DROP random", label, flush=True)
                continue
            # 单独测最后一个 ACK 丢了的情况。
            # client → server   DATA 50 照常发
            # server → client   第一个 ACK 50 在这里丢掉
            # client → server   等两秒，重发 DATA 50
            # server → client   第二个 ACK 50 放行
            # 命中后清空 forced_seq，不另外取随机数。
            if (source == server and pkt is not None and pkt.kind == ACK
                    and pkt.seq == forced_seq):
                print("DROP forced", label, flush=True)
                forced_seq = None
                continue
            # 再判重复。
            # 抽中了就马上发一份副本。
            # 原来那份还要继续往下走，所以这里不能 continue。
            # DUP 是信道复制的，和 client 超时重传分开记。
            if rng.random() < cfg.dup:
                sock.sendto(raw, dest)
                print("DUP", label, flush=True)
            # 最后算这个包要等多久。
            # delay 是毫秒，Timer 用秒。
            # 抽中 reorder 再多等 30～120 毫秒。
            # 比如 20 毫秒固定延迟再加 30 毫秒，共等 0.05 秒。
            wait = cfg.delay / 1000
            if rng.random() < cfg.reorder:
                wait += rng.uniform(0.03, 0.12)
            # HOLD 是推迟，DROP 才是丢包。
            # L1 连着发，后发的包能先到。
            # L2 还在等当前块的 ACK，下一块通常还没发。
            # 实际先后顺序以 server.log 的块号为准。
            if wait > 0:
                print(f"HOLD {label} wait_ms={wait * 1000:.3f}", flush=True)
                # 直接 sleep 会把下一包也堵住。
                # 这里用 Timer 单独等这一包。
                # raw 和 dest 在建定时器时就传进去。
                # 主循环可以马上接着收，到时间再转发这一份。
                timer = threading.Timer(wait, sock.sendto, args=(raw, dest))
                # 主进程退出，没到时间的包也会停。
                # 所以测乱序时发完还得给信道留点时间。
                timer.daemon = True
                timer.start()
            else:
                sock.sendto(raw, dest)


# run_lab.py 会导入上面的配置。
# 导入时不占端口，直接运行才开信道。
# 手动测完按 Ctrl+C 停。
if __name__ == "__main__":
    try:
        run(options())
    except KeyboardInterrupt:
        print("信道已停止。", flush=True)
