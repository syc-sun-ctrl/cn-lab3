"""在回环地址上启动独立进程，保存日志、样本和逐字节核对结果。"""
# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
# 一轮共 12 组，每组单独记日志。
# T0 先发 hello，接着传文件，最后跑双客户端。
# 原文件在 samples，结果在 summary.json。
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

# T4 和手动测试用同一份信道设置。
from channel import default_seed, T4_LOSS, T4_REORDER

# 从别的目录启动也能找到 udpclient.py。
HERE = Path(__file__).resolve().parent

# 先关掉四个开关，免得上次的丢包设置影响 T0。
# 每组自己的参数排在后面，后一个值生效。
# 比如先传 --loss 0，再传 --loss 0.05，实际用 5%。
CLEAN_CHANNEL = ("--loss", 0.0, "--delay", 0, "--dup", 0.0, "--reorder", 0.0)


# 文本取两个大小，图片和 ZIP 各一份。
# T3 和 T4 用同一份文本，只换信道条件。
def samples(folder):
    """文本逐行编号，方便观察块错序。用标准库生成 PNG，无需外部素材。"""
    # samples 只存原件。
    folder.mkdir()

    # 每行开头加 0000、0001、0002……
    # 整块内容都一样时，调换两块，MD5 也不会变。
    # 这里是行号，UDP 的块号另算。
    lines = "".join(f"{n:04} UDP | Data blocks must arrive in order.\n" for n in range(2000))
    # note50.txt   50 × 1024 = 51,200 字节
    # note64.txt   64 × 1024 = 65,536 字节
    for size in (50, 64):
        # 编码后按字节截取。
        # 用 write_bytes，Windows 不会把 LF 改成 CRLF。
        (folder / f"note{size}.txt").write_bytes(lines.encode()[:size*1024])

    # 这里拼的是 PNG 文件内部的块。
    # 长度 4 B  +  类型 4 B  +  内容  +  CRC 4 B
    def chunk(tag, body):
        # 长度只算 body，高位在前。
        # CRC 则要连同前面的类型一起算。
        return (struct.pack("!I", len(body)) + tag + body +
                struct.pack("!I", zlib.crc32(tag + body)))

    # 画一张 9 列、6 行的方格图，每格 16 × 16。
    w, h = 144, 96
    # 一行 1 + 144 × 3 = 433 字节。
    # 96 行未压缩数据合计 41,568 字节。
    pixels = bytearray()
    for y in range(h):
        # 行首的 0 表示不做滤波。
        pixels.append(0)
        for x in range(w):
            # 红色从左到右变，绿色从上到下变。
            # x // 16 和 y // 16 是格子的列号和行号。
            # 两者相加，偶数格的蓝色值 185，奇数格 220。
            pixels.extend((x + 38, 46 + y * 2, 185 + 35 * ((x // 16 + y // 16) % 2)))

    # PNG 文件头后面接三个块。
    # IHDR  宽、高、每个颜色 8 位、RGB 模式
    # IDAT  压缩后的像素数据
    # IEND  图片结束
    image = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack("!IIBBBBB", w, h, 8, 2, 0, 0, 0))
             + chunk(b"IDAT", zlib.compress(pixels)) + chunk(b"IEND", b""))
    # 图片末块通常不满 1024 字节，正好用来查补零问题。
    (folder / "grid.png").write_bytes(image)

    # L4 把同一张图和 50 块的文本一起打包。
    with zipfile.ZipFile(folder / "bundle.zip", "w") as archive:
        # 包里只留 lab/ 这一级目录。
        for name in ("note50.txt", "grid.png"):
            # 固定压缩包里记录的时间，免得光改时间就变了 MD5。
            entry = zipfile.ZipInfo("lab/" + name, (2026, 1, 1, 0, 0, 0))
            # 用 DEFLATE 压缩，接收端再读出两份原件。
            archive.writestr(entry, (folder / name).read_bytes(), zipfile.ZIP_DEFLATED)


# 几个进程共用当前的 Python。
# 加 -B，测试目录里不生成 .pyc。
# -X utf8 统一编码，-u 让 READY 立刻写到日志。
def command(args):
    # 路径里可能有空格，参数分开传。
    # 丢包率等数字也得先转成字符串。
    return [sys.executable, "-B", "-X", "utf8", "-u", str(HERE / args[0]), *map(str, args[1:])]


# 服务端和信道先启动，发送端最后启动。
# 两个服务都得边收包边等，不能先等它们退出。
# with 结束时只停掉这次启动的进程。
@contextmanager
def service(log, *args):
    """等待实际的 READY 输出。退出时只回收本轮创建的进程。"""
    # 报错和正常输出放一起，保留先后顺序。
    with log.open("wb") as output:
        proc = subprocess.Popen(command(args), stdout=output, stderr=subprocess.STDOUT)
        try:
            # 启动最多等 10 秒，用单调时钟计时。
            end = time.monotonic() + 10

            # 进程起来时端口可能还没绑好。
            # 等日志第一行出现 READY 再发包。
            while not log.read_bytes().startswith(b"READY"):
                # 退出码已经有值，说明进程提前停了。
                if proc.poll() is not None or time.monotonic() > end:
                    # 比如 9000 被占用，原因会记在 channel.log。
                    raise RuntimeError("进程未启动，请检查端口和日志 " + str(log))
                # 每隔 20 ms 查一次。
                time.sleep(0.02)

            # 到这里才启动下一方。
            yield proc
        finally:
            # echo 回一次就退出，其余服务还在等包。
            if proc.poll() is None:
                proc.terminate()
            # 等端口释放，再跑下一组。
            # 这 5 秒只管退出，不算进传文件的时间。
            proc.wait(timeout=5)


# 每个 client 只跑一遍。
# 等它发完，RESULT 才能读全。
def client(log, *args):
    with log.open("wb") as output:
        # 非零退出码说明程序出错，单独处理。
        subprocess.run(command(args), stdout=output, stderr=subprocess.STDOUT,
                       # 180 秒管整次发送，每块等 ACK 还是 2 秒。
                       timeout=180, check=True)


# ACK {"seq": 7} 拆成事件名和后面的 JSON。
# 只按第一个空格切，文件名里也可能有空格。
def entries(path, event):
    # 按原顺序取，重复块号不能去掉。
    return [json.loads(line.split(" ", 1)[1]) for line in path.read_text(encoding="utf8").splitlines()
            # 事件名后面还要带一个空格。
            if line.startswith(event + " ")]


# T0 只传 5 个字节。
# 收不到 hello 先查两个端口。
def echo(root, number):
    folder = root / "T0_echo"
    folder.mkdir()
    # 先开 server，等 9001 就绪。
    with service(folder / "server.log", "echo.py", "server") as server:
        # 去程  client → 9000 → 9001
        with service(folder / "channel.log", "channel.py", *CLEAN_CHANNEL, "--seed", number):
            # 回程  9001 → 9000 → client
            # client 应该从 9000 收到原样的 hello。
            client(folder / "client.log", "echo.py", "client")

            # server 发完回声就结束，正常退出返回 0。
            if server.wait(timeout=5):
                raise RuntimeError("回声服务异常退出")
    print("T0_echo  PASS  hello via 9000 -> 9001 -> 9000", flush=True)


# case 跑一组，传一个文件。
# 例如 T4_loss 用 note50.txt、L2、5% 丢包率。
# 三份日志都存在 T4_loss 里。
def case(root, number, label, name, mode, *options):
    # 同名样本按组分开存。
    folder = root / label
    folder.mkdir()
    # 各组都读 samples 里的原件。
    source = root / "samples" / name
    # 接收端用头块里的文件名另存一份。
    target = folder / "received" / name
    # 一块数据要对三份日志。
    # client 发了几次，channel 丢了哪个包，server 写了几次。
    server_log, link_log, sender_log = (folder / (k + ".log") for k in ("server", "channel", "client"))
    # 重开 server，不沿用上一组的文件进度。
    with service(server_log, "udpserver.py", "--out", target.parent):
        # 换了 client，信道也得重新记它的端口。
        # 种子相同，L2 多了 ACK，丢的块号也可能和 L1 不一样。
        with service(link_log, "channel.py", *CLEAN_CHANNEL, "--seed", number, *options):
            # 丢包和延迟由信道控制。
            # client 只区分 L1 直接发、L2 等确认。
            client(sender_log, "udpclient.py", source, "--mode", mode)
            # L1 发完就退出，最后几块可能还在路上。
            # 这组额外延迟最多 120 ms，给 L1 留 500 ms。
            # 等待时 client 已经结束，不影响它报的耗时。
            time.sleep(0.5 if mode == "l1" else 0.15)

    # client.log 里最后一条 RESULT 是发送统计。
    # 文件能不能对上，还得看 server 收到的内容。
    stats = entries(sender_log, "RESULT")[-1]
    # 同一块到两次就有两条 DATA。
    events = entries(server_log, "DATA")
    # 文本和图片都按字节比。
    raw = source.read_bytes()
    # 没有正式文件就记 None，.part 不算。
    # 空文件读到的是 b''。
    received = target.read_bytes() if target.is_file() else None

    # 以第 7 块的 ACK 丢了一次为例。
    # 第一次收到 7，写文件并回 ACK。
    # 第二次收到 7，只回 ACK。
    # seq      … 6, 7, 7, 8 …   收到的顺序
    # written  … 1, 1, 0, 1 …   这四次只写了三次
    # skipped  [7]              跳过重复块
    # same 直接比较字节，文件一样大也可能顺序不对。
    # 没收齐时 received_md5 记作 null。
    stats.update(case=label, mode=mode, settings=list(options),
                 same=received == raw, received_md5=hashlib.md5(received).hexdigest() if received is not None else None,
                 # True 算 1，False 算 0，求和就是写入块数。
                 seq=[e["seq"] for e in events], writes=sum(e["written"] for e in events),
                 skipped=[e["seq"] for e in events if not e["written"]],
                 # 第 7 块超时两次就记 [7, 7]。
                 timeout=[e["seq"] for e in entries(sender_log, "TIMEOUT")])
    # blocks 只数原来的数据块，重发也不会变。
    # 比如 50 块重发了两次，sent_data = 52。
    # 屏幕上的 equal 对应 JSON 里的 same。
    print(f"{label:<18} blocks={stats['blocks']} acks={stats['acks']} retries={stats['retries']} "
          f"writes={stats['writes']} seconds={stats['seconds']:.6f} equal={stats['same']}", flush=True)

    # 先核对 client 算的 MD5 和原件的 MD5。
    if stats["md5"] != hashlib.md5(raw).hexdigest():
        # 这一步有差异，先查发送端读的文件。
        raise RuntimeError("发送端 MD5 和原文件不符")
    # L1 丢包和乱序是两组对照，保留实际结果。
    # 这两组即使 equal=False，也继续测 L2。
    if label not in ("T4_l1_loss", "T4_l1_reorder"):
        # 其余组既要文件相同，也要写入次数对得上。
        if not stats["same"] or stats["writes"] != stats["blocks"]:
            raise RuntimeError("文件完整性或写入次数检查失败 " + label)
        # acks 只数数据块，头块的确认记在 meta_acks。
        if mode == "l2" and stats["acks"] != stats["blocks"]:
            # 例如 50 块收齐应有 50 次有效数据确认。
            raise RuntimeError("数据确认数量有误")

    # 只丢一次 ACK 50。
    # client 超时重发第 50 块，server 收到两次只写一次。
    # timeout 和 skipped 应该各有一个 50。
    if label == "T4_last_ack" and (stats["skipped"] != [50] or stats["timeout"] != [50]):
        raise RuntimeError("预期末块只写一次，并补发一次 ACK")

    # L4 核对整包后，再看里面的文件。
    if name.endswith(".zip"):
        with zipfile.ZipFile(target) as archive:
            # 压缩包内的两个路径如下。
            # lab/note50.txt
            # lab/grid.png
            for item in ("note50.txt", "grid.png"):
                # read 取出解压后的内容，直接跟 samples 比。
                if archive.read("lab/" + item) != (source.parent / item).read_bytes():
                    raise RuntimeError("压缩包内文件校验失败")
    # 每组返回一条记录。
    return stats


# L5 走 9010 端口，不走前面的 9000。
# 中转端只转发，文件在 bob 那边。
def relay(root):
    folder = root / "T5_L5"
    folder.mkdir()
    # 和 L3 共用 grid.png。
    origin = root / "samples" / "grid.png"
    # bob 收到的图另存到 inbox。
    inbox = folder / "inbox"
    # bob 先注册，服务端才能按昵称找到它。
    with service(folder / "relay.log", "l5.py", "server"):
        with service(folder / "bob.log", "l5.py", "receive", "bob", "--out", inbox) as bob:
            # 数据  alice → relay → bob
            # 确认  bob → relay → alice
            client(folder / "alice.log", "l5.py", "send", "alice", "bob", origin)
            # 等 bob 发完最后一个确认。
            # 再比 samples/grid.png 和 inbox/grid.png。
            if bob.wait(timeout=10) or origin.read_bytes() != (inbox / origin.name).read_bytes():
                raise RuntimeError("中转文件核对失败")
    print("T5_L5  PASS  alice -> relay -> bob  grid.png", flush=True)


# 按 T0、文件传输、L5 的顺序跑。
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    # 不传 --out 就按运行时间建目录。
    parser.add_argument("--out", type=Path, default=Path(time.strftime("run-%Y%m%d-%H%M%S")))
    parser.add_argument("--seed", type=int, help="默认用 channel.py 开头的 seed")
    args = parser.parse_args()

    # --seed 0 也算给了值。
    if args.seed is None:
        # 不传才读 channel.py，公开版还可以读 seed.txt。
        args.seed = default_seed()
    # 保留完整路径，方便找回日志。
    root = args.out.resolve()
    # 另开目录，防止误读上次收到的文件。
    if root.exists():
        parser.error("请选用新目录，以免覆盖已有结果")
    root.mkdir(parents=True)
    # 一轮只生成一次样本。
    samples(root / "samples")

    # 记录种子、Python 版本和系统。
    # 同一份文件跑两遍，耗时也会有差别。
    report = dict(seed=args.seed, python=platform.python_version(), os=platform.platform(),
                  time=time.strftime("%Y-%m-%d %H:%M:%S"), results=[])
    # 启动参数放在日志第一行。
    print(f"seed={args.seed}  Python {report['python']}  {report['os']}", flush=True)
    # 先走一次来回。
    echo(root, args.seed)

    # 每组按名字、文件、模式、信道参数排列。
    # T1 的报文格式在 protocol.py 里，各组共用。
    tests = [
        # T2  直接发 64 块，不等 ACK。
        ("T2_L1", "note64.txt", "l1"),
        # T3  不丢包，记下 50 块的停等耗时。
        ("T3_L2", "note50.txt", "l2"),

        # T4  每个包有 5% 的概率丢掉。
        # L1  从 server 收到的序列里找缺的块号。
        ("T4_l1_loss", "note50.txt", "l1", "--loss", T4_LOSS),
        # L2  DATA 和 ACK 都可能丢，超时就重发。
        ("T4_loss", "note50.txt", "l2", "--loss", T4_LOSS),

        # reorder=0.2 表示约两成的包会多等一会儿。
        # L1  后发的块可能先到，文件大小仍可能相同。
        ("T4_l1_reorder", "note50.txt", "l1", "--reorder", T4_REORDER),
        # L2  前一块没确认，下一块还没发。
        ("T4_reorder", "note50.txt", "l2", "--reorder", T4_REORDER),

        # 丢包和乱序同时开，仍用原来的 50 块。
        ("T4_mixed", "note50.txt", "l2", "--loss", T4_LOSS, "--reorder", T4_REORDER),
        # 单独丢第一次 ACK 50，复现 T3 的末块问题。
        # 这里的 50 是 note50.txt 的最后一块。
        ("T4_last_ack", "note50.txt", "l2", "--drop-ack-once", 50),

        # L3  传 PNG，末块按剩余字节数写。
        ("T5_L3", "grid.png", "l2"),
        # L4  头块先发压缩包名、大小和总块数。
        ("T5_L4", "bundle.zip", "l2"),
    ]

    # 各组用同一对端口，一次跑一组。
    for test in tests:
        # results 里的顺序和上面 tests 一样。
        report["results"].append(case(root, args.seed, *test))

    # L5 要开两个客户端，单独跑。
    relay(root)
    # 回声和中转只记是否通过。
    report.update(echo=True, relay=True)
    # summary.json 里每个 case 对应一个目录。
    # timeout 只有块号，丢的是 DATA 还是 ACK 要查 channel.log。
    # 例如 DROP random ACK seq=7 表示丢的是第 7 块的确认。
    (root / "summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf8")
    print("完成，记录目录", root)


# 单独导入 samples 做测试时，不启动这些进程。
if __name__ == "__main__":
    main()
