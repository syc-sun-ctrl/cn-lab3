# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""L5 选做：两个本机 UDP 客户端借助同一台服务器互传文件。"""
# 三个终端依次运行
# python l5.py server
# python l5.py receive bob --out inbox
# python l5.py send alice bob grid.png
# grid.png 放在发送端当前目录下。
# 重跑换个 --out，避开同名文件。
import argparse
# 比较 alice 和 bob 两边的 MD5。
import hashlib
import os
import re
# 每次注册、传文件都单独取一个 ID。
import secrets
import socket
# 两端用同一份格式打包、拆包。
import struct
# 未收齐时先用临时文件。
import tempfile
# 算超时间隔用 monotonic。
import time
from pathlib import Path, PureWindowsPath

# grid.png 共 30,423 字节。
# alice → relay → bob
# M0       文件大小和文件名
# D1～D29   各 1024 字节
# D30      还剩 727 字节
# F31      整张图的 MD5
# bob → relay → alice
# A0、A1、…、A30、A31，逐条回。
# 报头共 47 字节，偏移从 0 算。
# 0～1     固定为 U5
# 2        报文类型，1 字节
# 3～18    发送方昵称
# 19～34   接收方昵称
# 35～42   传输 ID
# 43～46   序号
# ! 表示网络字节序，高位在前。
HEADER = struct.Struct("!2sc16s16sQI")
# M 的前 8 字节放大小，后面跟文件名。
SIZE = struct.Struct("!Q")
# 一个满块连同报头是 1071 字节。
BLOCK = 1024
# 等两秒还没确认就重发。
TIMEOUT = 2
# 昵称最多 16 个 ASCII 字符。
NAME = re.compile(r"[a-zA-Z0-9_-]{1,16}")


# R 注册，M 文件信息，D 数据，F 结束。
# A 确认，E 报错，序号沿用原包的。
def pack(kind, src, dst, sid, seq, payload=b""):
    # 不够 16 字节的昵称由 struct 补零。
    return HEADER.pack(b"U5", kind, src.encode(), dst.encode(), sid, seq) + payload


# 一次 recv 收一个 UDP 包，末尾不用加分隔符。
def unpack(raw):
    # 先取报头，短于 47 字节会报 struct.error。
    flag, kind, src, dst, sid, seq = HEADER.unpack_from(raw)
    # 昵称去掉右边补的零，才能用来查地址。
    src = src.rstrip(b"\0").decode("ascii")
    dst = dst.rstrip(b"\0").decode("ascii")
    # 标志和两个昵称都要检查。
    if flag != b"U5" or not NAME.fullmatch(src) or not NAME.fullmatch(dst):
        raise ValueError("报头无效")
    # 从偏移 47 开始，文件里的零字节也保留。
    return kind, src, dst, sid, seq, raw[HEADER.size:]


# 中转用 9010，客户端各有一个临时端口。
# 例如 bob 从 53000 注册，发给 bob 就转到 53000。
# 昵称只用来找地址，限本机实验。
def relay(sock, address):
    # 启动顺序是 relay、bob、alice。
    # bob 还没注册时，M0 没地方转发。
    # relay 不保存离线消息。
    # bob 注册后，重发的 M0 才能到。
    # 文件和 MD5 都在客户端处理。
    sock.bind(address)
    # 昵称 → (IP, 端口)，服务重启后要重新注册。
    users = {}
    # 绑定成功再打 READY，脚本靠它启动客户端。
    print(f"READY relay {address[0]}:{address[1]}", flush=True)
    # 同一个端口收数据也收反向的确认。
    while True:
        try:
            # addr 是这个包实际来自的地址。
            raw, addr = sock.recvfrom(65535)
        except ConnectionResetError:
            # Windows 下对方退出可能报端口不可达。
            # 跳过这一次，继续接其他包。
            continue
        try:
            # 中转只读报头，文件内容不用拆。
            kind, src, dst, sid, seq, _ = unpack(raw)
        # 例如短包、乱码或昵称超出规定。
        except (ValueError, struct.error):
            # 这种包不登记，也不转发。
            continue
        # R 留给 relay 自己处理。
        if kind == b"R":
            # 同名再次注册时以新地址为准。
            users[src] = addr
            # 注册的 A0 由 relay 回，文件的 A0 由 bob 回。
            sock.sendto(pack(b"A", "relay", src, sid, seq), addr)
            # 两条 REGISTER 应能看到两个端口。
            print(f"REGISTER {src} {addr}", flush=True)
        # 来源要与登记的地址相同，目的昵称也得在线。
        # 没转出去的包由发送端超时重发。
        elif users.get(src) == addr and dst in users:
            # 原样转发，bob 从报头读到的源昵称仍是 alice。
            sock.sendto(raw, users[dst])
            # FORWARD 只记转发，文件是否保存要看 SAVED。
            print(f"FORWARD {src} -> {dst} {kind.decode('ascii', 'replace')} {seq}", flush=True)


# 发完等确认、收完等下一块，都用这个函数。
def read_until(sock, deadline):
    # 这一次等到 deadline 为止。
    while True:
        # 零散的错包不能把等待时间拉长。
        # 例如等了 1.7 秒才收到错包，还能等 0.3 秒。
        left = deadline - time.monotonic()
        # 时间到了就直接报超时。
        if left <= 0:
            raise socket.timeout
        # recv 最多再等 left 秒。
        sock.settimeout(left)
        # 客户端已 connect 到 relay，用 recv 即可。
        raw = sock.recv(65535)
        try:
            # 这里只拆包，外面再核对 ID 和序号。
            return unpack(raw)
        except (ValueError, struct.error):
            # 坏包跳过，截止时间不变。
            continue


# 同一时刻只等一个确认。
# 注册等 relay 回 A，传文件等对方回 A。
# 例如 D1 超时，又发了一次 D1。
# 这时两次的 A1 哪个先到都可以。
# 等 D2 时再来的 A1 就没用了。
def send_wait(sock, kind, me, peer, sid, seq, data=b""):
    # 发包方向 me → peer，确认方向 peer → me。
    # 重传用同一份字节，ID 和序号也不改。
    packet = pack(kind, me, peer, sid, seq, data)
    # 初发 1 次，最多再发 4 次。
    for attempt in range(5):
        # 第一次重发记 RETRY attempt=1。
        if attempt:
            print(f"RETRY seq={seq} attempt={attempt}", flush=True)
        # UDP 目标是 relay，报头里的目标才是 peer。
        sock.send(packet)
        # 每发一次，重新开始算两秒。
        deadline = time.monotonic() + TIMEOUT
        # 同一次等待可能收到好几个回包。
        while True:
            try:
                # num 对应原包序号，msg 可带错误原因。
                reply, src, dst, transfer, num, msg = read_until(sock, deadline)
            # 原包丢了和确认丢了，发送端都等不到 A。
            # 两种情况都重发当前包。
            except socket.timeout:
                # 退出内层等待，回到外层重试。
                break
            # 先对收发双方，再对 ID 和块号。
            # 上次传文件的 D2 也可能有个 A2。
            if (src, dst, transfer, num) != (peer, me, sid, seq):
                # 忽略旧确认，继续等本次的。
                continue
            # 例如 bob 已有同名图片，继续重发也存不下。
            if reply == b"E":
                # 错误信息用 UTF-8，乱码处用替代字符。
                raise ValueError(msg.decode("utf-8", "replace"))
            # 收到匹配的 A，调用方才会发下一包。
            if reply == b"A":
                return
    # 五次都没等到 A，也可能是回包丢了。
    raise TimeoutError(f"序号 {seq} 未收到确认，请检查对方是否已经注册")


# 头块 M0，数据块 D1～DN，结束包 F(N+1)。
# 文件大小     各块的字节数         结束包
# 0           无                   F1
# 2048        1024、1024           F3
# 2049        1024、1024、1         F4
def send_file(sock, me, peer, path):
    # 同一张图发两遍，sid 也要分开。
    sid = secrets.randbits(64)
    # 分块算同一个文件的 MD5。
    digest = hashlib.md5()
    # rb 读原始字节，换行不变。
    with path.open("rb") as f:
        # 取当前打开文件的长度，单位是字节。
        size = os.fstat(f.fileno()).st_size
        # 只传 grid.png，省去发送端的目录。
        # 文件名用 UTF-8，中文也能传。
        meta = SIZE.pack(size) + path.name.encode("utf-8")
        # 等 bob 建好临时文件并回 A0。
        send_wait(sock, b"M", me, peer, sid, 0, meta)
        # 第一个 D 从 1 开始。
        seq = 1
        # 读到空字节串就结束，不多发空块。
        while chunk := f.read(BLOCK):
            # 当前块收到 A 后再读下一块。
            send_wait(sock, b"D", me, peer, sid, seq, chunk)
            # 同一块即使重发，MD5 也只算一次。
            digest.update(chunk)
            # 发完最后一块，seq 正好是 F 的序号。
            seq += 1
    # F 里放整份文件的 MD5。
    # 传 16 字节原值，打印时才转成 32 个十六进制字符。
    send_wait(sock, b"F", me, peer, sid, seq, digest.digest())
    # 收到 F 的确认才打 SENT。块数只算 D。
    print(f"SENT {path.name} bytes={size} blocks={seq-1} md5={digest.hexdigest()}", flush=True)


# 接收目录由 bob 定，来包里只能带一个文件名。
# 例如 grid.png 可以，../grid.png 不行。
def filename(data):
    # 传入的 data 已跳过前 8 字节。
    name = data.decode("utf-8")
    # Windows 文件名不能以空格或点结尾。
    # 带盘符、路径或控制符的名字直接拒绝。
    # CON、NUL 等设备名也不能用。
    if (not name or len(name) > 255 or name.endswith((" ", "."))
            or re.search(r'[<>:"/\\|?*\x00-\x1f]', name)
            or PureWindowsPath(name).is_reserved()):
        raise ValueError("文件名不合法，只接受单个普通文件名")
    # 校验通过才拼到输出目录后面。
    return name


# active 记发送方和传输 ID。
# expected 是下一个要收的序号。
# remaining 只算还没收的文件字节。
# 以 grid.png 为例
# 收到         expected   remaining
# M0              1        30423
# D29            30          727
# D30            31            0
def receive_file(sock, me, out):
    # 临时文件和正式文件放在同一目录。
    # 已有目录可以用，已有同名文件不能覆盖。
    out.mkdir(parents=True, exist_ok=True)
    # bob 注册完才打 READY。
    print(f"READY receive {me}", flush=True)
    # tmp 是路径，f 是打开的文件。
    tmp = None
    f = None
    # bob 单独算一遍，再和 F 里的值比。
    digest = hashlib.md5()
    # 先等 0 号头块。
    expected = 0
    # 收到 M0 才知道这一次是谁发的。
    active = None
    # 保存完还要留一会儿补回 ACK。
    finished = False
    # 最多等两分钟开始接收。
    deadline = time.monotonic() + 120
    try:
        while True:
            try:
                # 先收包，再筛收件人和会话。
                kind, src, dst, sid, seq, data = read_until(sock, deadline)
            # 超时要看文件有没有存好。
            except socket.timeout:
                if finished:
                    # 文件已保存，补确认时间也到了。
                    return
                # 还在等数据或 F 就算接收失败。
                raise TimeoutError("等待文件超时")
            # 接收端只处理发给自己的 M、D、F。
            if dst != me or kind not in (b"M", b"D", b"F"):
                continue
            # 还没选中本次传输，先找 M0。
            if active is None:
                if kind != b"M" or seq != 0:
                    # 没拿到大小之前无法判断末块长度。
                    continue
                # 一次只收一个人的一份文件。
                active = (src, sid)
            # 开始以后，不接别的会话，也不提前确认后面的块。
            if active != (src, sid) or seq > expected:
                continue

            # 例如 D1 已写完，expected = 2。
            # A1 丢了，alice 会再发一次 D1。
            if seq < expected:
                # 回 A1，确认刚刚重发的那一块。
                sock.send(pack(b"A", me, src, sid, seq))
                # DUP 里的 written=0 表示没有再写。
                print(f"DUP seq={seq} written=0", flush=True)
                # 不重算 MD5，也不往前加序号。
                continue
            # 先处理重复包，重发的 F 也能拿到 A。
            if finished:
                continue
            # 走到这里刚好有 seq == expected。
            try:
                # M0 到了，先查文件名和大小。
                if expected == 0:
                    # unpack_from 只有一个值也会返回元组。
                    size, = SIZE.unpack_from(data)
                    # 跳过开头的 8 字节，剩下的是文件名。
                    target = out / filename(data[SIZE.size:])
                    # 开始收数据前先查一次重名。
                    if target.exists():
                        raise FileExistsError("同名文件已存在，拒绝覆盖")
                    # tmp 用系统分配的临时名字。
                    # 关掉文件后还需要用这个名字建硬链接。
                    f = tempfile.NamedTemporaryFile(dir=out, delete=False)
                    tmp = Path(f.name)
                    # 空文件的 remaining 为 0，接着就等 F1。
                    remaining = size
                # 还有字节没收完，只能接 D。
                elif remaining:
                    # 满块收 1024 字节。
                    # grid.png 最后只该收 727 字节。
                    if kind != b"D" or len(data) != min(BLOCK, remaining):
                        raise ValueError("数据块类型或长度错误")
                    # 按顺序直接往后写。
                    f.write(data)
                    # 不把报头、文件名算进 MD5。
                    digest.update(data)
                    # 末块可能不足 1024，按实收长度扣。
                    remaining -= len(data)
                # remaining 为 0，还差一个 F。
                else:
                    # 大小相同也可能写乱，再核对 MD5。
                    if kind != b"F" or data != digest.digest():
                        raise ValueError("结束报文缺失或 MD5 不一致")
                    # 关文件时把缓冲区里的内容写完。
                    f.close()
                    # NTFS 下用硬链接给临时文件起正式名。
                    # 传输中途若出现同名文件，这里会报错。
                    # 成功后删掉临时名，正式文件还在。
                    os.link(tmp, target)
                    # 建好链接才算保存成功。
                    finished = True
                    # SAVED 的块数和 MD5 应与 alice 的 SENT 一致。
                    print(f"SAVED {target.name} bytes={size} blocks={seq-1} md5={digest.hexdigest()}", flush=True)
            # 例如文件已存在、磁盘写入失败或头块太短。
            except (OSError, ValueError, struct.error) as exc:
                # 回 E，带上出错的序号和原因。
                sock.send(pack(b"E", me, src, sid, seq, str(exc).encode("utf-8")))
                # 本地也报错，跳过下面的成功确认。
                raise
            # 新包处理成功后再等下一个序号。
            expected += 1
            # 收到 D30 回 A30，此时 expected 已经是 31。
            sock.send(pack(b"A", me, src, sid, seq))
            # F 的确认也可能丢，不能发完就退出。
            # 多等 2.5 秒，给对方第一次超时重发留点时间。
            deadline = time.monotonic() + (TIMEOUT + 0.5 if finished else 120)
    # 收完或中途出错都要清理临时文件。
    finally:
        if f is not None:
            # Windows 下先关文件再删。
            f.close()
        if tmp is not None:
            # 只删本次的临时名，不碰已有文件。
            tmp.unlink(missing_ok=True)


# 三个终端里的记录
# relay   两条 REGISTER，对应 bob 和 alice
# bob     READY receive bob，已经可以收文件
# relay   最后转发 F 31 和 A 31
# bob     SAVED 表示文件已保存，alice 收到 A 31 才显示 SENT
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    # 必选一个角色，不能只运行 python l5.py。
    commands = parser.add_subparsers(dest="role", required=True)
    for role in ("server", "receive", "send"):
        cmd = commands.add_parser(role)
        # L5 单独用 9010，三个终端端口要一致。
        cmd.add_argument("--port", type=int, default=9010)
        # relay 留给中转端用。
        if role != "server":
            cmd.add_argument("name")
        if role == "receive":
            # 不写 --out 就存到当前目录的 inbox 下。
            cmd.add_argument("--out", type=Path, default=Path("inbox"))
        if role == "send":
            # send 后按发送方、接收方、文件路径的顺序填。
            cmd.add_argument("peer")
            cmd.add_argument("file", type=Path)
    args = parser.parse_args()
    # 三个进程都在本机跑。
    address = ("127.0.0.1", args.port)
    # IPv4 下的 UDP socket。
    # 退出 with 后释放本地端口。
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        if args.role == "server":
            # 中转端不用向自己注册。
            return relay(sock, address)
        # receive 只有自己的名字，send 还要检查对方的。
        for name in (args.name, getattr(args, "peer", args.name)):
            if not NAME.fullmatch(name) or name == "relay":
                parser.error("昵称需为 1–16 个英文字母、数字、下划线或短横线，不能使用 relay")
        # 同名会把注册表里对方的地址覆盖掉。
        if args.role == "send" and args.name == args.peer:
            parser.error("两个客户端必须使用不同昵称")
        # UDP connect 固定收发对端，不用握手。
        # 注册和发文件要用同一个本地端口。
        sock.connect(address)
        # 先 R0 → A0，后面的 M0 另取一个 ID。
        send_wait(sock, b"R", args.name, "relay", secrets.randbits(64), 0)
        if args.role == "receive":
            # 收完一份退出，再收就重开 receive。
            receive_file(sock, args.name, args.out)
        else:
            # 报头写对方昵称，实际发给 relay。
            send_file(sock, args.name, args.peer, args.file)


# import 这个文件时不占用端口。
if __name__ == "__main__":
    try:
        main()
    # Ctrl+C 停止中转。
    except KeyboardInterrupt:
        pass
    # 失败时输出原因，退出码非零。
    except (OSError, ValueError, struct.error) as error:
        raise SystemExit(f"L5 错误：{error}") from None
