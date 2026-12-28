# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""本机 UDP 信道模拟器。先启动服务器，再启动本程序，最后启动客户端。"""

import argparse
import random
import socket
import threading
from pathlib import Path

from protocol import ACK, DATA, HOST, META, decode

# 实验设置。信道按讲义附录改写，两个方向使用相同的转发规则。
# 手动测 T0、T2、T3 时四个开关都设成 0，先让包直接通过。
# 手动测 T4 先改 loss = 0.05，然后恢复 loss = 0，单独测 reorder = 0.2。
# 两项一起开，就能观察丢包和乱序同时出现的情况。
# 改完设置需要重启信道，启动时它会把实际用到的参数打印出来。
loss = 0.0            # 丢包概率，0.05 表示每个包有 5% 的机会丢掉
delay = 0             # 给每个正常转发的包增加的毫秒数
reorder = 0.0         # 选中的包额外延迟 30～120 毫秒
dup = 0.0             # 选中的包先多发一份
seed = 0              # 实验时填学号
listen_port = 9000    # client 把数据报发往这个端口
server_port = 9001    # server 在这里等信道转发

# 一键运行时，run_lab.py 仅在 T4 的相应组使用下列两个参数。
# 和手动设置分开放，T3 的无丢包对照就不会跟着 T4 一起变。
T4_LOSS = 0.05
T4_REORDER = 0.2

# 公开仓库的 seed 留为 0。本地也可以在 seed.txt 里单独填学号。
# 这个文件由 .gitignore 忽略，公开代码时不会带上它。
SEED_FILE = Path(__file__).with_name("seed.txt")


def default_seed():
    # 提交包使用上面的 seed。手动运行和一键测试共用同一个值。
    # 公开版可读取本地 seed.txt，换工作目录也能定位到它。
    # 如果两处都没填，就使用讲义的初始值 0。
    if seed != 0 or not SEED_FILE.is_file():
        return seed
    # Windows 记事本可能在文件开头写入 BOM，utf-8-sig 可以去掉它。
    # strip 去掉末尾的换行，剩下的数字才是学号。
    return int(SEED_FILE.read_text(encoding="utf-8-sig").strip())


# 直接运行 python channel.py 时使用文件开头的设置。
# 命令行适合做对照，只覆盖本次实验中给出的参数。
# 例如 python channel.py --loss 0.05 会让这次实验的丢包率变成 5%。
# 下一次不带参数重新启动，信道又会使用文件开头的值。
def options():
    parser = argparse.ArgumentParser(description="单个客户端与服务器间的双向 UDP 信道")
    # 两个端口分别归信道和接收端使用。
    # 如果改了信道端口，客户端发送的目标端口也要跟着改。
    # 如果更换服务器端口，也要告诉信道新的转发目标。
    parser.add_argument("--port", type=int, default=listen_port)
    parser.add_argument("--server-port", type=int, default=server_port)
    # loss、reorder 和 dup 都是 0 到 1 之间的概率，delay 的单位是毫秒。
    # delay 作用于每个正常转发的包，reorder 只额外推迟抽中的包。
    # dup 会让接收端看到两份内容相同的包，即使客户端只发了一次。
    parser.add_argument("--loss", type=float, default=loss)
    parser.add_argument("--delay", type=float, default=delay, help="固定时延（毫秒）")
    parser.add_argument("--reorder", type=float, default=reorder)
    parser.add_argument("--dup", type=float, default=dup)
    # 用 --seed 可以指定本次实验的种子，便于用同样的条件再测一次。
    # 专门丢一次 ACK 用来复现 T3 的末块确认问题，正常传输不启用。
    # 例如 50 块的文件用 --drop-ack-once 50，其他块的 ACK 照常转发。
    parser.add_argument("--seed", type=int, help="覆盖文件开头的随机种子")
    parser.add_argument("--drop-ack-once", type=int, help="附加测试，仅丢一次指定块号的 ACK")
    args = parser.parse_args()
    # 显式传入 --seed 0 也有效，只有不传这个参数时才需要找默认值。
    # 默认配置有误时及时提示，避免用了另一组随机数却没有发现。
    if args.seed is None:
        try:
            args.seed = default_seed()
        except (ValueError, OSError) as exc:
            parser.error(f"请检查 seed.txt 中的整数种子（{exc}）")
    # 这里会拒绝 5 这样的输入，5% 应该填 0.05。
    # 否则随机数总比 5 小，所有包都会被当作丢包处理。
    if not all(0 <= p <= 1 for p in (args.loss, args.reorder, args.dup)):
        parser.error("丢包、乱序及重复概率均应在 0 到 1 之间")
    # 负延迟没有意义，无穷大也不能交给后面的定时器。
    # 这里检查的是用户输入的毫秒数，转发前再换算成秒。
    if not 0 <= args.delay < float("inf"):
        parser.error("时延应为非负有限数")
    # 两个程序跑在同一台计算机上，不能绑定到同一个端口。
    # 端口 0 会让系统临时分配端口，和预先约好的目标不一致。
    if not (1 <= args.port <= 65535 and 1 <= args.server_port <= 65535
            and args.port != args.server_port):
        parser.error("信道和服务器应使用两个不同的有效端口")
    # 报头用 4 字节无符号整数存块号，最大值是 0xffffffff。
    # 0 号是头块，也可以单独测试它的 ACK。
    if args.drop_ack_once is not None and not 0 <= args.drop_ack_once <= 0xffffffff:
        parser.error("ACK 块号应为 0 至 4294967295 之间的整数")
    return args


# 启动顺序和讲义相同。
# 先用 udpserver.py 在 9001 等待，再启动本信道，最后用 udpclient.py 发文件。
# 发送方向为 client → 信道 9000 → server 9001。
# 回包方向为 server 9001 → 信道 9000 → client 的临时端口。
# 两个方向共用一个 socket，所以双方看到的来源端口都是 9000。
# T0 回声也走同一条路，只是把文件换成 hello。
def run(cfg):
    # 每次启动只创建一次随机数生成器，避免一收包就从头抽一次。
    # 用相同种子，收包顺序和参数也相同，得到的随机数序列就相同。
    # L1 只发数据，L2 还要回 ACK，两个模式使用随机数的次数可能不同。
    # 因此不能根据 L1 丢的块号推断 L2 一定也会丢同一块。
    rng = random.Random(cfg.seed)
    # 服务器端口预先约好，客户端的临时端口要等第一个包到达才知道。
    # 记录的是 IP 和端口这一对值。同一台机器上也要用端口区分进程。
    client = None
    server = (HOST, cfg.server_port)
    # None 表示没有指定要丢的确认。
    # 把临时状态放在局部变量里，便于第一次命中后关闭这个开关。
    forced_seq = cfg.drop_ack_once
    # SOCK_DGRAM 表示收发 UDP 数据报。
    # 信道在本机回环地址上绑定端口，不向外部网络转发。
    # 退出 with 时自动关闭这个 socket，便于下一组实验重新绑定。
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((HOST, cfg.port))
        # 先 bind 成功再发出 READY，启动脚本看到这一行才让 client 发包。
        # 从这一行也能确认端口、丢包率、乱序率和随机种子是否设置正确。
        # 检查末块实验时，最后一项应显示要丢弃的 ACK 块号。
        print(f"READY channel host={HOST} port={cfg.port} server_port={cfg.server_port} "
              f"loss={cfg.loss} delay={cfg.delay} reorder={cfg.reorder} dup={cfg.dup} "
              f"seed={cfg.seed} drop_ack_once={forced_seq}", flush=True)
        while True:
            try:
                # 一次 recvfrom 取出一个数据报和发送方地址。
                # 缓冲区给到 65535 字节，避免把报头后面的文件内容截掉。
                # raw 是原始字节，转发时不会把图片当成文字读写。
                raw, source = sock.recvfrom(65535)
            # 如果还没启动服务器，Windows 可能在下一次收包时报告目的端口不可达。
            # 这个错误跟随机丢包不同，所以日志中单独标成 UNREACHABLE。
            except ConnectionResetError:
                # Windows 在对端端口未监听时可能报告上一次发送失败。
                print("UNREACHABLE 检查对端是否已启动", flush=True)
                continue

            # 和讲义一样，一次启动固定服务一个客户端。换客户端时须重启信道。
            # 先记下客户端，再决定是否丢包。
            # 即使第一次的头块被丢掉，稍后重传时仍然能认出同一个发送方。
            # 新客户端可能换临时端口，所以换进程时要重新记录它的地址。
            if client is None and source != server:
                client = source
                print(f"CLIENT {client}", flush=True)
            # 按来源确定去向，不需要分析文件内容。
            # 从 client 来的发往 9001，从 9001 回来的发给之前记下的端口。
            # 不属于这两个地址的包就忽略，避免把另一个程序的包转进来。
            if source == client:
                dest = server
            elif source == server and client is not None:
                dest = client
            else:
                print(f"IGNORE {source}", flush=True)
                continue

            # 解码只用于日志和定点测试。普通的 hello 回声包也按原始字节转发。
            # 头块、文件块、确认分别显示为 META、DATA、ACK。
            # 打出类型和块号后，就能把双方日志里同一件事对上。
            # 没有实验报头的 hello 显示为 RAW，仍然可以正常做回声测试。
            pkt = decode(raw)
            label = f"RAW bytes={len(raw)}"
            if pkt is not None:
                kind = {META: "META", DATA: "DATA", ACK: "ACK"}[pkt.kind]
                label = f"{kind} seq={pkt.seq}"

            # 两个方向共用同一个随机数序列。先判断丢包，再判断重复，最后判断时延。
            # 第一步先决定丢不丢。random() 取值大于等于 0 且小于 1。
            # 阈值为 0.05 时，落在前 5% 区间的包会被丢掉。
            # 这是每包丢弃的概率，不能保证每 100 个包恰好丢 5 个。
            # continue 会直接开始接收下一个包，所以丢掉的包不再参与复制和延迟。
            if rng.random() < cfg.loss:
                print("DROP random", label, flush=True)
                continue
            # 附加对照只检查从服务器返回的 ACK，不会丢掉同号的数据块。
            # 单独做这个实验时，随机丢包率设为 0，DROP forced 就是指定的那一次。
            # 例如 DATA 50 已写好，ACK 50 却没送到，发送端会在两秒后重发。
            # 第二次回来的 ACK 50 要让它通过，所以命中后立刻清除指定的块号。
            # 没有启用这项对照时，判断过程不额外抽取随机数。
            if (source == server and pkt is not None and pkt.kind == ACK
                    and pkt.seq == forced_seq):
                print("DROP forced", label, flush=True)
                forced_seq = None
                continue
            # 第二步判断是否复制。
            # 被选中的包先立即发一份，原来的包仍继续执行下面的步骤。
            # 这里没有 continue，所以同一份数据最多会被信道转发两次。
            # 日志里出现 DUP 时，可以去服务器检查有没有重复写文件。
            if rng.random() < cfg.dup:
                sock.sendto(raw, dest)
                print("DUP", label, flush=True)
            # 第三步计算要等的时间。
            # 讲义里的 delay 用毫秒，Timer 用秒，所以先除以 1000。
            # reorder 命中时，按讲义再额外加 0.03 到 0.12 秒。
            # 例如固定延时 20 毫秒，额外抽到 30 毫秒，总共就会等 50 毫秒。
            wait = cfg.delay / 1000
            if rng.random() < cfg.reorder:
                wait += rng.uniform(0.03, 0.12)
            # HOLD 表示暂时留下这个包，到时间以后还会转发。
            # L1 连着发很多块，后面的包可能超过前面被推迟的包。
            # L2 每发一块都要等确认，延迟可能只增加耗时，未必会打乱文件。
            # 所以要以 server.log 里的实际块号顺序判断有没有乱序。
            if wait > 0:
                print(f"HOLD {label} wait_ms={wait * 1000:.3f}", flush=True)
                # 定时器单独等待，主循环可以继续收发其他包，后发的包才可能先到。
                # 如果在这里直接 sleep，后面来的包也只能跟着等，就很难模拟乱序。
                # 定时器保存本次的原始数据和目标地址，等时间到了再调用 sendto。
                # 主循环这时已经可以接收下一包，两个包的发出顺序就可能发生变化。
                timer = threading.Timer(wait, sock.sendto, args=(raw, dest))
                # 关闭信道时不让尚未触发的定时器阻止进程退出。
                # 跑完一组测试再停信道，给已延迟的包留足时间。
                timer.daemon = True
                timer.start()
            else:
                sock.sendto(raw, dest)


# 启动脚本只从这里导入配置时不能顺便占用 UDP 端口。
# 只有直接执行 channel.py 才绑定端口并进入循环。
# 做完一组手动实验可用 Ctrl+C 停掉本进程，然后切换参数。
if __name__ == "__main__":
    try:
        run(options())
    except KeyboardInterrupt:
        print("信道已停止。", flush=True)
