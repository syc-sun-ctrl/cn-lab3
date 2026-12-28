"""在回环地址上启动独立进程，保存日志、样本和逐字节核对结果。"""
# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
# 首次阅读从末尾的 main() 开始，先看 tests 中每次改变了什么。
# 脚本负责安排实验与核对文件，数据由独立进程通过 UDP 传输。
# 看结果先读 summary.json，再按测试名找各组的原始日志。
import argparse
import hashlib
import json
import platform
import struct
import subprocess
import sys
import time
import zipfile
import zlib
from contextlib import contextmanager
from pathlib import Path

# 种子、丢包率和乱序率都从 channel.py 读取，便于按讲义统一修改。
from channel import default_seed, T4_LOSS, T4_REORDER

# 在脚本所在目录找其他程序，结果目录则由 --out 单独指定。
HERE = Path(__file__).resolve().parent

# 每组先关掉手动实验留下的四个开关，再在命令行末尾指定这一组要改的值。
# 同一个参数出现两次时 argparse 采用后一个值。
# 这样在 T4 手动设过丢包后再跑整套实验，T0、T2 和 T3 仍能按无丢包条件测试。
CLEAN_CHANNEL = ("--loss", 0.0, "--delay", 0, "--dup", 0.0, "--reorder", 0.0)


# 一轮只生成一套样本，便于在不同信道条件下比较同一个文件。
# 文本用来观察块号，图片检验二进制传输，压缩包用来验证多文件归档。
def samples(folder):
    """文本逐行编号，方便观察块错序。用标准库生成 PNG，无需外部素材。"""
    # samples 目录只放原件，各接收端另有自己的输出目录。
    folder.mkdir()

    # 如果每块都填相同的字符，交换两个整块也可能看不出差别。
    # 所以每行加上 0000、0001 这样的编号，打开文件也能检查顺序。
    # 行号只供人阅读，真正的块号由发送端按字节划分后写入报头。
    lines = "".join(f"{n:04} UDP | Data blocks must arrive in order.\n" for n in range(2000))
    # 每块 1024 字节，两份文本刚好分成 50 块和 64 块。
    # 50 × 1024 = 51,200 字节，64 × 1024 = 65,536 字节。
    for size in (50, 64):
        # 先编码再截取，确保截的是字节数。
        # 用二进制写入还能避免系统把换行符改成两个字节。
        (folder / f"note{size}.txt").write_bytes(lines.encode()[:size*1024])

    # PNG 自身也有分块格式。此处的 chunk 用于组成图片，与 UDP 分块独立。
    # 一个 PNG 块依次存放长度、类型、内容和校验值。
    def chunk(tag, body):
        # !I 把长度写成 4 个字节，高位在前。长度只算 body。
        # CRC 覆盖 tag 和 body，便于读图软件发现损坏的块。
        return (struct.pack("!I", len(body)) + tag + body +
                # 校验值也占 4 字节，和长度一样采用网络字节序。
                struct.pack("!I", zlib.crc32(tag + body)))

    # PNG 真彩色测试图。每行第一个字节 0 表示不使用滤波。
    w, h = 144, 96
    # 一行需要 1 个滤波标记和 144 组 RGB 值，共 433 字节。
    # 用可增长的字节数组把各行拼起来，最后再压缩。
    pixels = bytearray()
    for y in range(h):
        # 这一个零是扫描行的附加标记，不占用任何像素的颜色分量。
        pixels.append(0)
        for x in range(w):
            # 红色沿横向变化，绿色沿纵向变化。
            # 蓝色每隔 16 个像素切换一次，生成易观察的棋盘格。
            # 两个整数除法得到当前格子的列号和行号，奇偶性决定蓝色深浅。
            pixels.extend((x + 38, 46 + y * 2, 185 + 35 * ((x // 16 + y // 16) % 2)))

    # 固定签名让读图软件识别 PNG。IHDR 记录宽高和颜色格式。
    # 8 表示每个颜色分量占 8 位，2 表示使用 RGB 真彩色。
    # IDAT 存压缩后的图像数据，IEND 标记图片结束。
    image = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack("!IIBBBBB", w, h, 8, 2, 0, 0, 0))
             + chunk(b"IDAT", zlib.compress(pixels)) + chunk(b"IEND", b""))
    # 图片通常不满整数块，适合检查最后一块有没有多写填充字节。
    (folder / "grid.png").write_bytes(image)

    # 归档里同时放入文本和图片，模拟传输整个文件夹。
    with zipfile.ZipFile(folder / "bundle.zip", "w") as archive:
        # 原文件路径和包内路径分开，压缩包不会带上电脑里的绝对路径。
        for name in ("note50.txt", "grid.png"):
            # 固定文件时间，避免每次重新打包时仅因时间变化而改变 MD5。
            entry = zipfile.ZipInfo("lab/" + name, (2026, 1, 1, 0, 0, 0))
            # 包内路径统一以 lab/ 开头，后面可直接按路径取出成员比较。
            archive.writestr(entry, (folder / name).read_bytes(), zipfile.ZIP_DEFLATED)


# 使用当前 Python 解释器，避免电脑上不同版本的 Python 混用。
# -B 不保存字节码缓存，-X utf8 统一日志编码。
# -u 关闭输出缓冲，父进程才能及时读到 READY。
def command(args):
    # 参数逐项传入，含空格的文件路径也能作为单个参数。
    # 例如命令中的数值 0.05 会先转成字符串，再由信道程序解析为浮点数。
    return [sys.executable, "-B", "-X", "utf8", "-u", str(HERE / args[0]), *map(str, args[1:])]


# 接收端和信道需要边运行边等待客户端，所以用 Popen 后台启动。
# 这里把服务的生存期限制在 with 代码块内。
# 即使发送中途出错，离开 with 仍会执行 finally 回收服务。
@contextmanager
def service(log, *args):
    """等待实际的 READY 输出。退出时只回收本轮创建的进程。"""
    # 正常输出和报错都写进日志，启动失败时可在同一个文件追查原因。
    with log.open("wb") as output:
        # 日志文件直接交给子进程写入，不必在父进程中逐条转发输出。
        proc = subprocess.Popen(command(args), stdout=output, stderr=subprocess.STDOUT)
        try:
            # 单调时钟不受系统时间调整影响，用它计算启动截止时间。
            end = time.monotonic() + 10

            # 创建进程不等于已绑定端口。等到 READY 再让下一方发包。
            # 直接固定睡一秒，在慢机器上可能不够，在快机器上又会多等。
            while not log.read_bytes().startswith(b"READY"):
                # poll() 返回 None 表示仍在运行。提前退出或超过截止时间都算失败。
                if proc.poll() is not None or time.monotonic() > end:
                    # 例如 9000 端口已被占用时，信道绑定失败，错误详情在 channel.log。
                    raise RuntimeError("进程未启动，请检查端口和日志 " + str(log))
                # 每次检查间隔 20 毫秒，避免空转耗费处理器。
                time.sleep(0.02)

            # 此时执行调用方 with 里的代码，调用方还能用 proc 等待进程退出。
            yield proc
        finally:
            # 回声服务会自行退出，持续监听的服务才需要主动停止。
            if proc.poll() is None:
                proc.terminate()
            # 等子进程真正结束，再让下一组复用端口。
            # 这里的 5 秒只用于等待服务清理，不参与文件传输计时。
            proc.wait(timeout=5)


# 发送方执行一次就结束，父进程等它完成后才汇总数据。
# 这与需要并行运行的服务不同，所以此处用 run。
def client(log, *args):
    with log.open("wb") as output:
        # check=True 会把非零退出码报告为错误，便于区分执行失败与普通丢包。
        subprocess.run(command(args), stdout=output, stderr=subprocess.STDOUT,
                       # 180 秒限制整个客户端运行时间。单个数据块的 2 秒超时由客户端控制。
                       timeout=180, check=True)


# 例如 ACK {"seq": 7}，按第一个空格分成事件名和 JSON 内容。
# 只切一次，保留 JSON 字段之间的空格，再把它解析为字典。
def entries(path, event):
    # 按日志顺序读取，不去掉重复项。相同的块号可能正是重传证据。
    return [json.loads(line.split(" ", 1)[1]) for line in path.read_text(encoding="utf8").splitlines()
            # 匹配事件名后的空格，避免把同前缀的别种事件算进去。
            if line.startswith(event + " ")]


# T0 只测一条 hello 的往返路径，先排除地址和端口问题。
# 若此处无法通信，暂时不用检查文件格式、块号或 ACK。
def echo(root, number):
    folder = root / "T0_echo"
    folder.mkdir()
    # 启动顺序是回声服务、信道、客户端。先确保接收方在线。
    with service(folder / "server.log", "echo.py", "server") as server:
        # 回声服务监听 9001，客户端却发往 9000，让信道负责中转。
        with service(folder / "channel.log", "channel.py", *CLEAN_CHANNEL, "--seed", number):
            # 回复也经过信道，所以客户端看到的回包源端口应为 9000。
            # hello 内容很短，不需要头块或文件名，便于单独检查数据原样返回。
            client(folder / "client.log", "echo.py", "client")

            # wait() 返回进程退出码。回声服务只需处理一次请求，成功时返回 0。
            if server.wait(timeout=5):
                raise RuntimeError("回声服务异常退出")
    print("T0_echo  PASS  hello via 9000 -> 9001 -> 9000", flush=True)


# 每次测试只传一份文件，输出一条可以直接写入汇总的记录。
# label 标识实验组，name 指明样本，mode 决定发送方是否等确认。
# 例如 options 为 ("--loss", 0.05) 时，信道按 5% 的概率丢包。
def case(root, number, label, name, mode, *options):
    # 按测试名分开保存，同一个 note50.txt 会在多组实验中反复传输。
    folder = root / label
    folder.mkdir()
    # 样本和接收件分开放，防止后面的比较误用上一次收到的文件。
    source = root / "samples" / name
    # received 下保留原文件名，所以也能借此检查接收端是否正确解析了名字。
    target = folder / "received" / name
    # 排查顺序是 client 发了什么、channel 丢了什么、server 写了什么。
    # 把三个日志中同一块的记录对齐，就能还原一次往返过程。
    server_log, link_log, sender_log = (folder / (k + ".log") for k in ("server", "channel", "client"))
    # 每组重启服务和信道，清空上一组的会话状态和客户端地址。
    with service(server_log, "udpserver.py", "--out", target.parent):
        # 同一种子让信道从相同的随机序列开始。
        # L2 比 L1 多了反向确认，因此同一种子也未必会丢相同块号。
        with service(link_log, "channel.py", *CLEAN_CHANNEL, "--seed", number, *options):
            # 只把 mode 交给客户端，网络条件则由上面信道的 options 独立控制。
            # L1 发完便可退出，L2 则要等末块确认回来才能正常结束。
            client(sender_log, "udpclient.py", source, "--mode", mode)
            # L1 不等确认，给仍在信道中等待的包留足到达时间。
            # 这里的额外等待发生在发送方退出后，不计入 RESULT 的发送耗时。
            # 本轮测试中信道随机增加的延时最多为 120 毫秒。
            time.sleep(0.5 if mode == "l1" else 0.15)

    # RESULT 记录发送端的块数、确认数、重传次数、耗时和原文件摘要。
    # 取最后一条完整结果，接下来再补上来自接收端的观察。
    stats = entries(sender_log, "RESULT")[-1]
    # 每到一个数据块就有一次 DATA 事件，同一块可能出现多次。
    events = entries(server_log, "DATA")
    # 按字节读取原件，文本、图片和压缩包都能用同一种方法比较。
    raw = source.read_bytes()
    # 文件没传完时，接收目录可能只有临时文件。此时把结果记为 None。
    # 空文件的内容是 b""，要与缺少文件区分开。
    received = target.read_bytes() if target.is_file() else None

    # same 逐字节比较两份文件，可发现长度相同但顺序不同的情况。
    # received_md5 留作人工核对，未得到完整文件时不给它计算摘要。
    # seq 保留到达顺序。例如 [6, 7, 7, 8] 表示第 7 块收到了两次。
    # written 是布尔值，求和时 True 算 1，False 算 0。
    # 上例若只写入了三块，writes 就是 3，skipped 中应出现重复的 7。
    # timeout 来自发送端，列出每次没等到确认的块号，保留重复项。
    # 仅凭超时不能判断丢包方向，还要和信道的 DROP 事件核对。
    stats.update(case=label, mode=mode, settings=list(options),
                 same=received == raw, received_md5=hashlib.md5(received).hexdigest() if received is not None else None,
                 # 到达序列与实际写入次数并列保存，检查去重时应同时查看。
                 seq=[e["seq"] for e in events], writes=sum(e["written"] for e in events),
                 skipped=[e["seq"] for e in events if not e["written"]],
                 # 例如两次超时都在第 7 块，列表中就应保留两个 7。
                 timeout=[e["seq"] for e in entries(sender_log, "TIMEOUT")])
    # 屏幕只打印便于横向比较的几个统计量，完整序列留在汇总文件里。
    # blocks 表示原始数据块数。若重传 2 次，实际发送的数据包数还要增加。
    print(f"{label:<18} blocks={stats['blocks']} acks={stats['acks']} retries={stats['retries']} "
          f"writes={stats['writes']} seconds={stats['seconds']:.6f} equal={stats['same']}", flush=True)

    # 先重算原件的 MD5，确认发送端报告的摘要确实来自这份样本。
    if stats["md5"] != hashlib.md5(raw).hexdigest():
        # 若发送端连原件的摘要都没有算对，就不能把差异归因于信道。
        raise RuntimeError("发送端 MD5 和原文件不符")
    # 两组 L1 故障测试用于观察丢包和乱序后果，允许出现 equal=False。
    # 也可能这次碰巧传对，所以只保留实际结果，不预设一定失败。
    if label not in ("T4_l1_loss", "T4_l1_reorder"):
        # 其余实验既要内容完全相同，也要恰好写入规定的块数。
        if not stats["same"] or stats["writes"] != stats["blocks"]:
            raise RuntimeError("文件完整性或写入次数检查失败 " + label)
        # 第 0 块是元数据，单独记录它的确认。这里仅核对数据块的 ACK 数。
        if mode == "l2" and stats["acks"] != stats["blocks"]:
            # 例如 50 块文件正常完成时应有 50 个数据确认，重传不增加原始块数。
            raise RuntimeError("数据确认数量有误")

    # 此测试专门丢一次第 50 块的 ACK。第 50 块已经写入，但发送端还不知道。
    # 发送端应超时一次，接收端应跳过一次重复末块，并再次确认。
    # 直接与 [50] 比较，同时检查块号和次数，多重传一次也能发现。
    if label == "T4_last_ack" and (stats["skipped"] != [50] or stats["timeout"] != [50]):
        raise RuntimeError("预期末块只写一次，并补发一次 ACK")

    # L4 先比较压缩包本身，再解压核对包内各个成员。
    if name.endswith(".zip"):
        with zipfile.ZipFile(target) as archive:
            # 直接读取压缩包里的字节，无需把文件解压到磁盘上。
            # 按打包时使用的 lab/ 路径找成员，分别与原始图片和文本比较。
            for item in ("note50.txt", "grid.png"):
                # 比较的是解压后的实际内容，单看压缩包里的文件名无法判断数据是否一致。
                if archive.read("lab/" + item) != (source.parent / item).read_bytes():
                    raise RuntimeError("压缩包内文件校验失败")
    # 返回本组统计，供 main 统一保存。中途若有异常，已生成的日志仍可查看。
    return stats


# L5 让两个客户端通过中转服务传图，使用独立的注册和转发协议。
# 服务器只负责转发，因此应到真正的接收方 bob 的目录检查文件。
def relay(root):
    folder = root / "T5_L5"
    folder.mkdir()
    # 复用 L3 的图片，可直接核对两种传输途径得到的文件。
    origin = root / "samples" / "grid.png"
    # 接收目录与发送目录分离，便于核对两端同名文件。
    inbox = folder / "inbox"
    # 先启动中转服务，再让 bob 注册。注册后服务器才能按昵称找到接收地址。
    with service(folder / "relay.log", "l5.py", "server"):
        with service(folder / "bob.log", "l5.py", "receive", "bob", "--out", inbox) as bob:
            # alice 发送给 bob，数据经服务器转发，确认也沿反方向经过服务器。
            # 对照 alice.log、relay.log 和 bob.log，可追踪同一个块号的转发路径。
            client(folder / "alice.log", "l5.py", "send", "alice", "bob", origin)
            # 等 bob 处理完最后的确认再读文件。
            # 退出码检查接收程序是否正常结束，逐字节比较检查内容是否正确。
            if bob.wait(timeout=10) or origin.read_bytes() != (inbox / origin.name).read_bytes():
                raise RuntimeError("中转文件核对失败")
    print("T5_L5  PASS  alice -> relay -> bob  grid.png", flush=True)


# 这里安排完整的一轮测试。想只看各组实验的区别，可以先读 tests 列表。
def main():
    # --help 会显示文件开头的用途说明和可选参数。
    parser = argparse.ArgumentParser(description=__doc__)
    # 默认目录名包含日期和时间，也可用 --out 指定一个新目录。
    parser.add_argument("--out", type=Path, default=Path(time.strftime("run-%Y%m%d-%H%M%S")))
    parser.add_argument("--seed", type=int, help="默认用 channel.py 开头的 seed")
    args = parser.parse_args()

    # 显式传入 0 同样有效，只有省略 --seed 时才需要读取默认值。
    if args.seed is None:
        # 先取 channel.py 开头的学号。公开版没有填学号时，再读本地 seed.txt。
        args.seed = default_seed()
    # 转成绝对路径，便于从终端输出找到本轮的结果目录。
    root = args.out.resolve()
    # 不复用已有目录，防止上次留下的接收件让这次失败看起来像成功。
    if root.exists():
        parser.error("请选用新目录，以免覆盖已有结果")
    # parents=True 允许在指定的多级目录中创建新的结果目录。
    root.mkdir(parents=True)
    # 所有组共用这套样本，换信道参数时不会重新生成文件。
    samples(root / "samples")

    # 记录系统版本、解释器版本和种子，方便日后复查。
    # 相同参数有助于重现实验条件，实际耗时仍会受系统调度影响。
    report = dict(seed=args.seed, python=platform.python_version(), os=platform.platform(),
                  time=time.strftime("%Y-%m-%d %H:%M:%S"), results=[])
    # 先把参数打印到屏幕上，途中若有异常也能知道本次运行使用了什么配置。
    print(f"seed={args.seed}  Python {report['python']}  {report['os']}", flush=True)
    # 先做回声自检，确认基本收发正常再开始文件传输。
    echo(root, args.seed)

    # 每行依次写测试名、文件名和模式，后面的可选参数交给信道。
    # T1 是报文设计，贯穿后续各组，因此没有单独的 T1 进程。
    tests = [
        # T2 不设置网络故障，按收到的先后顺序写文件，先验证基本分块收发。
        ("T2_L1", "note64.txt", "l1"),
        # T3 记录正常情况下的停等耗时，给之后同一份 50 块文本的传输作对照。
        ("T3_L2", "note50.txt", "l2"),

        # 5% 是每个包被丢弃的概率，不代表每 100 个包必定丢 5 个。
        # 先看 L1 收到的块号有无缺口，再看下面的 L2 能否补齐。
        ("T4_l1_loss", "note50.txt", "l1", "--loss", T4_LOSS),
        # 数据和确认都经过信道，任一方向丢包都可能让发送方超时。
        ("T4_loss", "note50.txt", "l2", "--loss", T4_LOSS),

        # 0.2 表示额外延迟的概率，实际顺序要看接收日志。
        # L1 连续发包，后发的包可能比前面被延迟的包更早到达。
        ("T4_l1_reorder", "note50.txt", "l1", "--reorder", T4_REORDER),
        # L2 等收到上一块的 ACK 再发下一块，延迟可能只表现为耗时增加。
        ("T4_reorder", "note50.txt", "l2", "--reorder", T4_REORDER),

        # 同时引入两种故障，观察重传后的文件内容是否仍与原件一致。
        ("T4_mixed", "note50.txt", "l2", "--loss", T4_LOSS, "--reorder", T4_REORDER),
        # 单独丢弃末块的第一次确认，不必依靠随机丢包碰巧触发这个边界情况。
        # 这份文本正好有 50 块，因此指定块号为 50。更换样本时也要核对末块号。
        ("T4_last_ack", "note50.txt", "l2", "--drop-ack-once", 50),

        # L3 用图片检验二进制读写，特别留意不足 1024 字节的最后一块。
        ("T5_L3", "grid.png", "l2"),
        # L4 传压缩包，接收后还要检查里面的目录和两份文件。
        ("T5_L4", "bundle.zip", "l2"),
    ]

    # 按顺序逐组运行，避免不同实验同时占用相同的端口。
    for test in tests:
        # 星号把元组展开为位置参数，case 收到的顺序与测试表一致。
        report["results"].append(case(root, args.seed, *test))

    # 中转使用两名客户端，启动方式与前面的测试不同，单独安排在最后。
    relay(root)
    # 只有回声和中转检查都完成，才会记下这两个通过标志。
    report.update(echo=True, relay=True)
    # 汇总中的每个 case 对应同名子目录，可据此找到原始日志。
    # 例如检查丢包时，先看 timeout 里的块号，再去 channel.log 查丢的是哪种包。
    # indent=2 让每一组的明细分行排列，方便直接在文本编辑器中查看。
    (root / "summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf8")
    print("完成，记录目录", root)


# 直接运行脚本才启动实验。单独导入 samples 等函数时不占用端口。
if __name__ == "__main__":
    main()
