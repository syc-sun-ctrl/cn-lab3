# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""L5 选做：两个本机 UDP 客户端借助同一台服务器互传文件。"""
import argparse
import hashlib
import os
import re
import secrets
import socket
import struct
import tempfile
import time
from pathlib import Path, PureWindowsPath

# 报头依次为标志、类型、源昵称、目的昵称、传输 ID、序号。其余字节就是负载。
HEADER = struct.Struct("!2sc16s16sQI")
SIZE = struct.Struct("!Q")
BLOCK = 1024
TIMEOUT = 2
NAME = re.compile(r"[a-zA-Z0-9_-]{1,16}")


def pack(kind, src, dst, sid, seq, payload=b""):
    return HEADER.pack(b"U5", kind, src.encode(), dst.encode(), sid, seq) + payload


def unpack(raw):
    flag, kind, src, dst, sid, seq = HEADER.unpack_from(raw)
    src = src.rstrip(b"\0").decode("ascii")
    dst = dst.rstrip(b"\0").decode("ascii")
    if flag != b"U5" or not NAME.fullmatch(src) or not NAME.fullmatch(dst):
        raise ValueError("报头无效")
    return kind, src, dst, sid, seq, raw[HEADER.size:]


def relay(sock, address):
    # 注册表只在内存中保存。服务器既不写文件，也不代替接收端确认数据。
    sock.bind(address)
    users = {}
    print(f"READY relay {address[0]}:{address[1]}", flush=True)
    while True:
        try:
            raw, addr = sock.recvfrom(65535)
        except ConnectionResetError:
            # Windows 会把已退出客户端的端口不可达消息交给 recvfrom。
            continue
        try:
            kind, src, dst, sid, seq, _ = unpack(raw)
        except (ValueError, struct.error):
            continue
        if kind == b"R":
            users[src] = addr
            sock.sendto(pack(b"A", "relay", src, sid, seq), addr)
            print(f"REGISTER {src} {addr}", flush=True)
        elif users.get(src) == addr and dst in users:
            sock.sendto(raw, users[dst])
            print(f"FORWARD {src} -> {dst} {kind.decode('ascii', 'replace')} {seq}", flush=True)


def read_until(sock, deadline):
    # 对一次等待设置总时限，防止无关报文不断重置超时。
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            raise socket.timeout
        sock.settimeout(left)
        raw = sock.recv(65535)
        try:
            return unpack(raw)
        except (ValueError, struct.error):
            continue


def send_wait(sock, kind, me, peer, sid, seq, data=b""):
    # 停等方式。只有会话、方向和序号全都吻合的 ACK 才算数。
    packet = pack(kind, me, peer, sid, seq, data)
    for attempt in range(5):
        if attempt:
            print(f"RETRY seq={seq} attempt={attempt}", flush=True)
        sock.send(packet)
        deadline = time.monotonic() + TIMEOUT
        while True:
            try:
                reply, src, dst, transfer, num, msg = read_until(sock, deadline)
            except socket.timeout:
                break
            if (src, dst, transfer, num) != (peer, me, sid, seq):
                continue
            if reply == b"E":
                raise ValueError(msg.decode("utf-8", "replace"))
            if reply == b"A":
                return
    raise TimeoutError(f"序号 {seq} 未收到确认，请检查对方是否已经注册")


def send_file(sock, me, peer, path):
    sid = secrets.randbits(64)
    digest = hashlib.md5()
    with path.open("rb") as f:
        size = os.fstat(f.fileno()).st_size
        meta = SIZE.pack(size) + path.name.encode("utf-8")
        send_wait(sock, b"M", me, peer, sid, 0, meta)
        seq = 1
        while chunk := f.read(BLOCK):
            send_wait(sock, b"D", me, peer, sid, seq, chunk)
            digest.update(chunk)
            seq += 1
    # F 携带整个文件的 MD5。接收端校验并保存后，才回应这条报文。
    send_wait(sock, b"F", me, peer, sid, seq, digest.digest())
    print(f"SENT {path.name} bytes={size} blocks={seq-1} md5={digest.hexdigest()}", flush=True)


def filename(data):
    name = data.decode("utf-8")
    if (not name or len(name) > 255 or name.endswith((" ", "."))
            or re.search(r'[<>:"/\\|?*\x00-\x1f]', name)
            or PureWindowsPath(name).is_reserved()):
        raise ValueError("文件名不合法，只接受单个普通文件名")
    return name


def receive_file(sock, me, out):
    # 一次只接收一个会话。临时文件和目标文件同目录，失败时清理临时文件。
    out.mkdir(parents=True, exist_ok=True)
    print(f"READY receive {me}", flush=True)
    tmp = None
    f = None
    digest = hashlib.md5()
    expected = 0
    active = None
    finished = False
    deadline = time.monotonic() + 120
    try:
        while True:
            try:
                kind, src, dst, sid, seq, data = read_until(sock, deadline)
            except socket.timeout:
                if finished:
                    return
                raise TimeoutError("等待文件超时")
            if dst != me or kind not in (b"M", b"D", b"F"):
                continue
            if active is None:
                if kind != b"M" or seq != 0:
                    continue
                active = (src, sid)
            if active != (src, sid) or seq > expected:
                continue

            # 如果 ACK 丢失，会再次收到旧序号。只补回 ACK，不能把同一块写两遍。
            if seq < expected:
                sock.send(pack(b"A", me, src, sid, seq))
                print(f"DUP seq={seq} written=0", flush=True)
                continue
            if finished:
                continue
            try:
                if expected == 0:
                    size, = SIZE.unpack_from(data)
                    target = out / filename(data[SIZE.size:])
                    if target.exists():
                        raise FileExistsError("同名文件已存在，拒绝覆盖")
                    f = tempfile.NamedTemporaryFile(dir=out, delete=False)
                    tmp = Path(f.name)
                    remaining = size
                elif remaining:
                    if kind != b"D" or len(data) != min(BLOCK, remaining):
                        raise ValueError("数据块类型或长度错误")
                    f.write(data)
                    digest.update(data)
                    remaining -= len(data)
                else:
                    if kind != b"F" or data != digest.digest():
                        raise ValueError("结束报文缺失或 MD5 不一致")
                    f.close()
                    # 硬链接只会创建新名称，即使此时出现同名文件也不会覆盖。
                    os.link(tmp, target)
                    finished = True
                    print(f"SAVED {target.name} bytes={size} blocks={seq-1} md5={digest.hexdigest()}", flush=True)
            except (OSError, ValueError, struct.error) as exc:
                sock.send(pack(b"E", me, src, sid, seq, str(exc).encode("utf-8")))
                raise
            expected += 1
            sock.send(pack(b"A", me, src, sid, seq))
            # 最后一次 ACK 也可能丢失，保留一个重传周期再退出。
            deadline = time.monotonic() + (TIMEOUT + 0.5 if finished else 120)
    finally:
        if f is not None:
            f.close()
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="role", required=True)
    for role in ("server", "receive", "send"):
        cmd = commands.add_parser(role)
        cmd.add_argument("--port", type=int, default=9010)
        if role != "server":
            cmd.add_argument("name")
        if role == "receive":
            cmd.add_argument("--out", type=Path, default=Path("inbox"))
        if role == "send":
            cmd.add_argument("peer")
            cmd.add_argument("file", type=Path)
    args = parser.parse_args()
    address = ("127.0.0.1", args.port)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        if args.role == "server":
            return relay(sock, address)
        for name in (args.name, getattr(args, "peer", args.name)):
            if not NAME.fullmatch(name) or name == "relay":
                parser.error("昵称需为 1–16 个英文字母、数字、下划线或短横线，不能使用 relay")
        if args.role == "send" and args.name == args.peer:
            parser.error("两个客户端必须使用不同昵称")
        # UDP connect 限定对端为中转服务器，不会建立 TCP 连接。
        sock.connect(address)
        send_wait(sock, b"R", args.name, "relay", secrets.randbits(64), 0)
        if args.role == "receive":
            receive_file(sock, args.name, args.out)
        else:
            send_file(sock, args.name, args.peer, args.file)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except (OSError, ValueError, struct.error) as error:
        raise SystemExit(f"L5 错误：{error}") from None
