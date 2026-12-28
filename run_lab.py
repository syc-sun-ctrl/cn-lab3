"""在回环地址上启动独立进程，保存日志、样本和逐字节核对结果。"""
# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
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

from channel import SEED_FILE

HERE = Path(__file__).resolve().parent


def samples(folder):
    """文本逐行编号，方便观察块错序。用标准库生成 PNG，无需外部素材。"""
    folder.mkdir()
    lines = "".join(f"{n:04} UDP | Data blocks must arrive in order.\n" for n in range(2000))
    for size in (50, 64):
        (folder / f"note{size}.txt").write_bytes(lines.encode()[:size*1024])

    def chunk(tag, body):
        return (struct.pack("!I", len(body)) + tag + body +
                struct.pack("!I", zlib.crc32(tag + body)))

    # PNG 真彩色测试图。每行第一个字节 0 表示不使用滤波。
    w, h = 144, 96
    pixels = bytearray()
    for y in range(h):
        pixels.append(0)
        for x in range(w):
            pixels.extend((x + 38, 46 + y * 2, 185 + 35 * ((x // 16 + y // 16) % 2)))
    image = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack("!IIBBBBB", w, h, 8, 2, 0, 0, 0))
             + chunk(b"IDAT", zlib.compress(pixels)) + chunk(b"IEND", b""))
    (folder / "grid.png").write_bytes(image)
    with zipfile.ZipFile(folder / "bundle.zip", "w") as archive:
        for name in ("note50.txt", "grid.png"):
            entry = zipfile.ZipInfo("lab/" + name, (2026, 1, 1, 0, 0, 0))
            archive.writestr(entry, (folder / name).read_bytes(), zipfile.ZIP_DEFLATED)


def command(args):
    return [sys.executable, "-B", "-X", "utf8", "-u", str(HERE / args[0]), *map(str, args[1:])]


@contextmanager
def service(log, *args):
    """等待实际的 READY 输出。退出时只回收本轮创建的进程。"""
    with log.open("wb") as output:
        proc = subprocess.Popen(command(args), stdout=output, stderr=subprocess.STDOUT)
        try:
            end = time.monotonic() + 10
            while not log.read_bytes().startswith(b"READY"):
                if proc.poll() is not None or time.monotonic() > end:
                    raise RuntimeError("进程未启动，请检查端口和日志 " + str(log))
                time.sleep(0.02)
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=5)


def client(log, *args):
    with log.open("wb") as output:
        subprocess.run(command(args), stdout=output, stderr=subprocess.STDOUT,
                       timeout=180, check=True)


def entries(path, event):
    return [json.loads(line.split(" ", 1)[1]) for line in path.read_text(encoding="utf8").splitlines()
            if line.startswith(event + " ")]


def echo(root, number):
    folder = root / "T0_echo"
    folder.mkdir()
    with service(folder / "server.log", "echo.py", "server") as server:
        with service(folder / "channel.log", "channel.py", "--seed", number):
            client(folder / "client.log", "echo.py", "client")
            if server.wait(timeout=5):
                raise RuntimeError("回声服务异常退出")
    print("T0_echo  PASS  hello via 9000 -> 9001 -> 9000", flush=True)


def case(root, number, label, name, mode, *options):
    folder = root / label
    folder.mkdir()
    source = root / "samples" / name
    target = folder / "received" / name
    server_log, link_log, sender_log = (folder / (k + ".log") for k in ("server", "channel", "client"))
    with service(server_log, "udpserver.py", "--out", target.parent):
        with service(link_log, "channel.py", "--seed", number, *options):
            client(sender_log, "udpclient.py", source, "--mode", mode)
            # L1 不等确认，给仍在信道中等待的包留足到达时间。
            time.sleep(0.5 if mode == "l1" else 0.15)
    stats = entries(sender_log, "RESULT")[-1]
    events = entries(server_log, "DATA")
    raw = source.read_bytes()
    received = target.read_bytes() if target.is_file() else None
    stats.update(case=label, mode=mode, settings=list(options),
                 same=received == raw, received_md5=hashlib.md5(received).hexdigest() if received is not None else None,
                 seq=[e["seq"] for e in events], writes=sum(e["written"] for e in events),
                 skipped=[e["seq"] for e in events if not e["written"]],
                 timeout=[e["seq"] for e in entries(sender_log, "TIMEOUT")])
    print(f"{label:<18} blocks={stats['blocks']} acks={stats['acks']} retries={stats['retries']} "
          f"writes={stats['writes']} seconds={stats['seconds']:.6f} equal={stats['same']}", flush=True)
    if stats["md5"] != hashlib.md5(raw).hexdigest():
        raise RuntimeError("发送端 MD5 和原文件不符")
    if label not in ("T4_l1_loss", "T4_l1_reorder"):
        if not stats["same"] or stats["writes"] != stats["blocks"]:
            raise RuntimeError("文件完整性或写入次数检查失败 " + label)
        if mode == "l2" and stats["acks"] != stats["blocks"]:
            raise RuntimeError("数据确认数量有误")
    if label == "T4_last_ack" and (stats["skipped"] != [50] or stats["timeout"] != [50]):
        raise RuntimeError("预期末块只写一次，并补发一次 ACK")
    if name.endswith(".zip"):
        with zipfile.ZipFile(target) as archive:
            for item in ("note50.txt", "grid.png"):
                if archive.read("lab/" + item) != (source.parent / item).read_bytes():
                    raise RuntimeError("压缩包内文件校验失败")
    return stats


def relay(root):
    folder = root / "T5_L5"
    folder.mkdir()
    origin = root / "samples" / "grid.png"
    inbox = folder / "inbox"
    with service(folder / "relay.log", "l5.py", "server"):
        with service(folder / "bob.log", "l5.py", "receive", "bob", "--out", inbox) as bob:
            client(folder / "alice.log", "l5.py", "send", "alice", "bob", origin)
            if bob.wait(timeout=10) or origin.read_bytes() != (inbox / origin.name).read_bytes():
                raise RuntimeError("中转文件核对失败")
    print("T5_L5  PASS  alice -> relay -> bob  grid.png", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path(time.strftime("run-%Y%m%d-%H%M%S")))
    parser.add_argument("--seed", type=int, help="默认读 seed.txt，没有则为 0")
    args = parser.parse_args()
    if args.seed is None:
        args.seed = int(SEED_FILE.read_text(encoding="utf-8-sig")) if SEED_FILE.exists() else 0
    root = args.out.resolve()
    if root.exists():
        parser.error("请选用新目录，以免覆盖已有结果")
    root.mkdir(parents=True)
    samples(root / "samples")
    report = dict(seed=args.seed, python=platform.python_version(), os=platform.platform(),
                  time=time.strftime("%Y-%m-%d %H:%M:%S"), results=[])
    print(f"seed={args.seed}  Python {report['python']}  {report['os']}", flush=True)
    echo(root, args.seed)
    tests = [
        ("T2_L1", "note64.txt", "l1"),
        ("T3_L2", "note50.txt", "l2"),
        ("T4_l1_loss", "note50.txt", "l1", "--loss", 0.05),
        ("T4_loss", "note50.txt", "l2", "--loss", 0.05),
        ("T4_l1_reorder", "note50.txt", "l1", "--reorder", 0.2),
        ("T4_reorder", "note50.txt", "l2", "--reorder", 0.2),
        ("T4_mixed", "note50.txt", "l2", "--loss", 0.05, "--reorder", 0.2),
        ("T4_last_ack", "note50.txt", "l2", "--drop-ack-once", 50),
        ("T5_L3", "grid.png", "l2"),
        ("T5_L4", "bundle.zip", "l2"),
    ]
    for test in tests:
        report["results"].append(case(root, args.seed, *test))
    relay(root)
    report.update(echo=True, relay=True)
    (root / "summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf8")
    print("完成，记录目录", root)


if __name__ == "__main__":
    main()
