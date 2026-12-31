# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""用法：python udpserver.py --out received --port 9001，按 Ctrl+C 退出。"""

# 信道把文件转到本机 9001。
# META   文件名、大小和总块数
# DATA   到了哪一块，有没有写入
# SAVED  实际保存的文件名和 MD5
import argparse
import hashlib
import os
from pathlib import Path
import socket
import tempfile
import time

# decode 先拆报头。
# handle 再分头块和数据块。
from protocol import DATA, HOST, L1, L2, META, FileInfo, decode, log

# 存完文件还得记着最后一个块号。
# 万一 ACK 50 丢了，下一份 DATA 50 还要回 ACK。
# client 最多等 (1 + 30) × 2 = 62 秒。
# 这里留 120 秒，够它重试。
IDLE_LIMIT = 120


# 没收齐时只留 .part。
# 收齐再改名，重复跑也能保留旧文件。
def publish(temp, name):
    """同目录内发布已写完的文件。若名字已用，在扩展名前加 (1)、(2)……"""
    # 头块里的名字已经检查过。
    # 只换文件名，不换接收目录。
    original = temp.with_name(name)
    # 先试原名，重名再加编号。
    index = 0
    while True:
        # 始终从原文件名算，别把编号一层层加上去。
        target = original
        if index:
            # 比如 data.zip 已经存在，
            # 下一份用 data (1).zip，后缀不变。
            target = original.with_name(f"{original.stem} ({index}){original.suffix}")
        # 直接试着保存。
        # 先查名字再改名，中间仍可能重名。
        try:
            if os.name == "nt":
                # Windows 下重名会抛 FileExistsError。
                # 临时文件就在同一目录，直接改名。
                temp.rename(target)
            else:
                # Unix 的 rename 可能覆盖原文件。
                # 先建硬链接，目标已存在时会失败。
                # 成功后两个名字指向同一份数据。
                os.link(temp, target)
                # 去掉临时名，正式文件还在。
                temp.unlink()
            # SAVED 里记实际用的文件名。
            return target
        # 只在重名时换编号，其他错误交给外层。
        except FileExistsError:
            index += 1


# 每传一个文件新建一份记录。
# 计数、MD5、临时文件都各自保存。
class Transfer:
    """保存一次传输的进度。收到重发的 META 时，不能重新打开或清空文件。"""

    # note50.txt 的 META 里写了 50 块。
    # 刚收到 META 时，实际写了 0 块。
    def __init__(self, out, mode, info):
        # L1 还是 L2 由头块决定。
        self.mode = mode
        # 留着文件大小和块数，接下来要核对长度。
        self.info = info
        # count 只数写进文件的块。
        # L2 写完第 6 块，接下来就等 7。
        # L1 可能先收到 9，不能拿最大块号当数量。
        self.count = 0
        # 记下最后一次收包的时间，用来清理旧记录。
        self.last_seen = time.monotonic()
        # 按写入的先后算 MD5，顺序乱了也能查出来。
        self.digest = hashlib.md5()
        # 临时文件按二进制写，保留换行和零字节。
        # 临时名随机，两个同名文件也能分开。
        # 关闭后还要改名，所以不能自动删除。
        self.stream = tempfile.NamedTemporaryFile(dir=out, suffix=".part", delete=False)
        self.temp = Path(self.stream.name)
        # done 后只补发 ACK，不再写文件。
        self.done = False

    # 收齐后才调用 save。
    # 少了第 35 块时，等不到第 50 次写入。
    def save(self):
        # 先把缓冲区里剩下的内容写完。
        # Windows 下文件没关，改名也可能失败。
        self.stream.close()
        target = publish(self.temp, self.info.name)
        # 改名成功后才标记完成。
        self.done = True
        # bytes 取保存后的实际大小。
        # MD5 和 client 的 RESULT 对照。
        log("SAVED", name=target.name, md5=self.digest.hexdigest(), blocks=self.count,
            bytes=target.stat().st_size)

    # 记录过期或正常退出时调用。
    def close(self):
        # 只清掉没收齐的 .part 文件。
        if not self.done:
            self.stream.close()
            # 文件已被移走时也能正常退出。
            self.temp.unlink(missing_ok=True)

    # 写文件和回 ACK 要分开判断。
    # L2 收到重复块，只做后一步。
    def receive(self, packet):
        """返回是否需要发 ACK。只给已写入的块发 ACK，乱序超前块不确认。"""
        # 这里拿到的是 DATA，块号从 1 开始。
        seq = packet.seq
        # 按总大小再核对一次这块的长度。
        # 2050 字节分成 1024、1024、2 三块。
        # 越界块号的预期长度为 0，合法 DATA 至少 1 字节。
        valid = self.info.block_size(seq) == len(packet.payload)
        # 例如 L2 已经写完 1～6，收到的包长度都对。
        # 块号    写入    回包
        #   6      否     ACK 6，上一份可能丢了
        #   7      是     ACK 7
        #   8      否     暂不确认，还缺 7
        # L1 直接按到达顺序写，不查重复。
        written = valid and not self.done and (self.mode == L1 or seq == self.count + 1)
        if written:
            # 只写文件内容，前面的 18 字节报头不要写。
            self.stream.write(packet.payload)
            # 没写入的块不参与 MD5 计算。
            self.digest.update(packet.payload)
            # 不足 1024 字节的末块也算 1 块。
            # 文件大小不能直接用 count × 1024 来算。
            self.count += 1
        # 两次收到第 17 块，日志有两行。
        # seq=17  written=true   第一次写入
        # seq=17  written=false  第二次跳过
        log("DATA", seq=seq, written=written)
        # 写够 META 给出的块数就保存。
        # L1 可能凑够了数量却写乱顺序，还要比 MD5。
        if written and self.count == self.info.blocks:
            # 末块先保存再回 ACK。
            self.save()
        # 新块写完后 count 刚好等于 seq。
        # 重复的块号也满足 seq <= count。
        # 第 50 块写完后再收到 50，仍能确认。
        # 大于 count 说明这块还没写过。
        return self.mode == L2 and valid and seq <= self.count


# 报头已经拆好，按传输记录找对应文件。
# META 建记录，DATA 接着这份记录写。
def handle(sock, out, sessions, packet, addr):
    # 经过信道的包都来自 9000。
    # 同一个端口靠会话号区分不同文件。
    key = (addr, packet.session)
    # 第一次见到这个会话号，state 是 None。
    # 先到的是 DATA 时不能凭空建文件。
    state = sessions.get(key)
    # 头块只用来读文件信息。
    if packet.kind == META:
        # 先核对文件名和总块数。
        # 例如 1025 字节只报 1 块就不对。
        info = FileInfo.parse(packet.payload)
        # ACK 0 丢了，client 会再发 META。
        # 只在第一次收到时创建临时文件。
        if state is None:
            state = sessions[key] = Transfer(out, packet.mode, info)
            # META 是预计值，SAVED 是实际值。
            log("META", name=info.name, bytes=info.size, blocks=info.blocks)
            # 空文件没有第 1 块。
            if info.blocks == 0:
                state.save()  # 空文件没有 DATA，元数据一到就能完成。
        # 同一个会话号不能中途换文件或模式。
        # 遇到冲突，保留先来的那份。
        elif state.info != info or state.mode != packet.mode:
            return
        # L2 重复收到相同的头块也回 ACK 0。
        send_ack = state.mode == L2
    elif packet.kind == DATA:
        # 没有头块就不知道该写到哪里。
        # L1 丢了 META，后面的 DATA 就都写不进去。
        if state is None or state.mode != packet.mode:
            # 用 reason 和普通的重复块区分。
            log("DATA", seq=packet.seq, written=False, reason="no matching META")
            return
        # 返回值只表示是否回 ACK。
        send_ack = state.receive(packet)
    else:
        # 不用给 ACK 再回 ACK。
        return

    # 120 秒按空闲时间算，传得慢也能继续。
    state.last_seen = time.monotonic()
    # 头块和数据块都从这里回 ACK。
    # 去程和回程都经过信道，两个方向都可能丢包。
    if send_ack:
        # addr 是信道的回包地址。
        # ACK 带收到的块号，文件内容留空。
        # 已经写到 9，又收到 8，就只回 ACK 8。
        sock.sendto(packet.ack().encode(), addr)


# server 绑定一次就能收多个文件。
# 换客户端时要重启的是 channel。
def serve(out, port):
    # 创建目录失败时不会打印 READY。
    out.mkdir(parents=True, exist_ok=True)
    # 进度只存在内存里，重启后要从头传。
    sessions = {}
    # 本机 IPv4，UDP 收发。
    # 一次 recvfrom 收一个包，直接拆报头。
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        # 这里的端口和 channel.py 的 server_port 一样。
        sock.bind((HOST, port))
        # 没收到包也每秒检查一次过期记录。
        # client 等 ACK 的 2 秒是另一回事。
        sock.settimeout(1)
        # 等到 READY 再启动信道。
        log("READY", host=HOST, port=port)
        try:
            # 每次处理完一块才收下一块。
            # 两份包一起来，第二份也能看到更新后的 count。
            while True:
                # 只算经过了几秒，不用系统日期。
                now = time.monotonic()
                # 先复制一份列表，后面才能从原字典里删记录。
                for key, state in list(sessions.items()):
                    if now - state.last_seen > IDLE_LIMIT:
                        # 完成的只删记录，没收齐的还得清临时文件。
                        sessions.pop(key).close()
                try:
                    # 一整块要收 18 + 1024 = 1042 字节。
                    # 缓冲区只给 1024 会截断或报错。
                    # addr 后面还要用来回 ACK。
                    raw, addr = sock.recvfrom(65535)
                except socket.timeout:
                    # 一秒没包就继续等，不能当成传完了。
                    continue
                # 检查标志、类型和长度。
                packet = decode(raw)
                if packet is None:
                    # 格式不对的包直接丢掉。
                    continue
                # 报头格式正确后，再检查会话号。
                # 迟到的块仍归原来的文件。
                try:
                    handle(sock, out, sessions, packet, addr)
                # 例如头块的文件名带了目录。
                except ValueError as exc:
                    log("REJECT", error=str(exc))
                # 读写文件和发 ACK 都可能报系统错误。
                # 日志单独记 ERROR，和信道丢包分开。
                except OSError as exc:
                    # 写到一半出错，不再接着这份记录写。
                    key = (addr, packet.session)
                    # 创建临时文件失败时，记录可能还没建好。
                    if key in sessions:
                        sessions.pop(key).close()
                    log("ERROR", error=str(exc))
        # Ctrl+C 会走这里，直接强制结束可能留下 .part。
        finally:
            for state in sessions.values():
                state.close()


# 两次对照可以分开存。
# 例如 --out clean 和 --out loss。
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="接收发往本机的 UDP 文件")
    # 接收目录和原文件目录分开。
    parser.add_argument("--out", type=Path, default=Path("received"), help="保存目录")
    # 默认 server 监听 9001，channel 监听 9000。
    parser.add_argument("--port", type=int, default=9001, help="接收端口")
    args = parser.parse_args()
    # 端口填 0 会临时分配，信道找不到它。
    if not 1 <= args.port <= 65535:
        parser.error("端口应为 1～65535")
    # 先开接收端，再开信道和客户端。
    try:
        serve(args.out, args.port)
    # 退出时关闭 socket，释放端口。
    except KeyboardInterrupt:
        print("服务器已停止。", flush=True)
