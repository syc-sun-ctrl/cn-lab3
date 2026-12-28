# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""用法：python udpserver.py --out received --port 9001，按 Ctrl+C 退出。"""

# 本程序负责收文件，默认监听本机 9001。客户端先发给 9000 的信道。
# 对照实验时可分别观察三个事件。
# META 说明已经取得文件信息，DATA 记录每一次数据到达，
# SAVED 才说明接收端已把文件保存为正式文件。
import argparse
import hashlib
import os
from pathlib import Path
import socket
import tempfile
import time

# 两端共用首部和类型定义，防止把块号读成数据长度。
# 接收过程分两步，decode 拆开公共报头，handle 再处理不同载荷。
from protocol import DATA, HOST, L1, L2, META, FileInfo, decode, log

# 收到最后一块以后，要把“文件已保存”和“会话已结束”分开考虑。
# 如果最后一个 ACK 在回程丢了，客户端还会按原来的会话号重发。
# 第一次发送也要等一次，连同 30 次重发约有 62 秒的等待时间。
# 保留完成记录的时间要长于客户端连续重试的总时长（30 × 2 秒）。
IDLE_LIMIT = 120


# 接收过程中只使用临时名，避免传到一半就看到一个疑似完整的文件。
# 收齐以后再决定最终文件名，重复做实验时可以保留前几次结果。
def publish(temp, name):
    """同目录内发布已写完的文件。若名字已用，在扩展名前加 (1)、(2)……"""
    # 文件名已通过 FileInfo.parse 检查，不能带有目录分隔符。
    # 这里只替换临时文件的名字，实际存放位置仍由本机指定。
    original = temp.with_name(name)
    # 第一次优先尝试原名。已有同名文件时才从 1 开始编号。
    index = 0
    while True:
        # 每次从原名生成候选名，避免产生“照片 (1) (2).png”这样的名字。
        target = original
        if index:
            # 把编号放在最后一个扩展名前，便于系统继续识别文件类型。
            # 例如已有 data.zip，第二份保存为 data (1).zip。
            target = original.with_name(f"{original.stem} ({index}){original.suffix}")
        # 直接尝试保存，让文件系统判断是否重名。
        # 若先查询名字再保存，两个操作之间仍有可能出现同名文件。
        try:
            if os.name == "nt":
                # Windows 的 rename 在目标已存在时会报 FileExistsError。
                # 临时文件已在输出目录里，可直接改名，无需把整份数据再读一遍。
                temp.rename(target)
            else:
                # Unix 上 rename 可能覆盖目标，改用不覆盖已有文件的硬链接。
                # 硬链接让同一份数据暂时对应两个名字，要求文件系统支持它。
                # 只有新名字成功建立，下一行才会移除临时名字。
                os.link(temp, target)
                # 删除旧名字后，数据仍可通过刚建立的正式名字访问。
                temp.unlink()
            # 返回实际使用的路径，便于在 SAVED 记录里找到本次接收的文件。
            return target
        # 只有重名才需要换编号重试。磁盘已满、权限不足等错误继续上报。
        except FileExistsError:
            index += 1


# 一个 Transfer 对象跟踪一次文件传输。
# 同一端口可以先后发送不同文件，每次传输都有自己的计数和临时文件。
class Transfer:
    """保存一次传输的进度。收到重发的 META 时，不能重新打开或清空文件。"""

    # 例如接收一份 50 KiB 的文本时，头块已声明共有 50 个数据块。
    # 刚收到头块时，文件里还没有内容，下一次应该等的是第 1 块。
    def __init__(self, out, mode, info):
        # 模式在头块中确定。后续数据不能在 L1 和 L2 之间切换。
        self.mode = mode
        # 保留文件大小和块数，之后可以据此检查每个块的预期长度。
        self.info = info
        # count 统计写入了几块。收到一个包不一定要把计数加一。
        # 在 L2 中已经按序写完前 count 块，因此下一块必为 count + 1。
        # 在 L1 中可能先收到大块号，count 不能用作已收到的最大块号。
        self.count = 0
        # 记录最近一次活动的时间，便于回收长时间没有后续报文的会话。
        self.last_seen = time.monotonic()
        # 接收端按实际写入的顺序计算 MD5，正好可以检查 L1 的乱序现象。
        self.digest = hashlib.md5()
        # 二进制临时文件能接收任意字节，换行和零字节都按原样保留。
        # 同名文件同时传输也要有各自的临时名字，避免相互覆盖。
        # delete=False 让文件关闭后仍然存在，便于稍后完成改名。
        self.stream = tempfile.NamedTemporaryFile(dir=out, suffix=".part", delete=False)
        self.temp = Path(self.stream.name)
        # done 记录是否已经保存。完成的会话仍可处理重发的最后一个块。
        self.done = False

    # 保存前只能在目录中看到 .part 文件。
    # 若实验中只留下这种临时文件，应对照 META 和 DATA 行检查缺块。
    def save(self):
        # 文件流可能还有缓冲数据，关闭时会把剩余字节交给系统。
        # 在 Windows 下，先关闭还能避免改名时文件仍被占用。
        self.stream.close()
        target = publish(self.temp, self.info.name)
        # 只有正式文件名已经生效才标记完成，避免保存失败却发出成功确认。
        self.done = True
        # 这里记录实际保存的名字和长度。出现重名时要按日志里的名字核对。
        # MD5 取自刚才写入的内容，运行器还会重新打开成品逐字节比较。
        log("SAVED", name=target.name, md5=self.digest.hexdigest(), blocks=self.count,
            bytes=target.stat().st_size)

    # 会话闲置过久或程序正常退出时，统一在这里收尾。
    def close(self):
        # 完成的文件必须保留。没收齐的临时文件才需要关闭和清理。
        if not self.done:
            self.stream.close()
            # 若临时文件已经不存在，就不必再次报告文件缺失。
            self.temp.unlink(missing_ok=True)

    # 下面分别判断数据长度是否正确、是否需要写入以及是否要回 ACK。
    # 例如 ACK 丢失后的重发，长度正确，也应确认，但不应该追加到文件。
    def receive(self, packet):
        """返回是否需要发 ACK。只给已写入的块发 ACK，乱序超前块不确认。"""
        # 文件内容从第 1 块起算，0 号头块由另一个分支处理。
        seq = packet.seq
        # 公共报头只给出本包的载荷长度，还要拿它和整份文件的约定核对。
        # 例如 2050 字节分三块，前两块各 1024 字节，第三块只能有 2 字节。
        # 超出范围的块号预期长度为 0，而有效的 DATA 至少有 1 字节。
        valid = self.info.block_size(seq) == len(packet.payload)
        # L1 按到达顺序写，不去重。L2 只接受下一块，重复块跳过写入。
        # 假设 L2 已写完第 1 至第 6 块。
        # 第 6 块再来属于重复，第 8 块先来说明中间缺了一块。
        # 这两种情况都不能直接接在文件尾部，当前只能写第 7 块。
        # L1 不限制到达顺序，正好可以用它观察网络故障对文件内容的影响。
        written = valid and not self.done and (self.mode == L1 or seq == self.count + 1)
        if written:
            # 只写载荷。若报头也写进去，每块就会平白多出 18 字节。
            self.stream.write(packet.payload)
            # 写入、更新摘要和增加计数放在同一分支，重复报文不会改变 L2 的摘要。
            self.digest.update(packet.payload)
            # 即使最后一块只有 1 字节，它也占一个完整块号。
            # 因此写入的总字节数要另外查看文件大小，不能简单用 count 乘 1024。
            self.count += 1
        # 保留所有到达记录，包括被跳过的副本。
        # 例如日志中连续出现两次第 17 块，但只有一次 written 为 true，
        # 就能区别“收到两次”和“写了两次”。
        log("DATA", seq=seq, written=written)
        # 总块数已经由头块给出，无需另发结束包。
        # L1 凑够数量时也会保存，可能存在错序或重复，要再核对 MD5。
        if written and self.count == self.info.blocks:
            # 先关闭文件并改名，再确认最后一块。出错时不会误报成功。
            self.save()
        # 计数在文件完成后保留。即使末块 ACK 丢失，也能再次确认同一块。
        # 第一次成功写入时，count 已加一，当前块号恰好等于 count。
        # 旧块的序号小于或等于 count，重复确认能让等待中的客户端继续。
        # 超前块号大于 count，不予确认，避免让客户端误以为缺口已补齐。
        return self.mode == L2 and valid and seq <= self.count


# 这里把一个已经解码的数据报分派给它所属的传输。
# 头块负责建立状态，之后的数据块沿用这个状态。
def handle(sock, out, sessions, packet, addr):
    # 从本机信道转过来的包，来源地址通常相同。
    # 再加会话号才能区分先后两次传输，防止迟到的数据混入新文件。
    key = (addr, packet.session)
    # 第一次遇到该组合时会查到 None。只有 META 可以从零建立传输。
    # 若一开始就收到 DATA，先记录现象，让客户端按自己的超时策略处理。
    state = sessions.get(key)
    # META 中有字节数、总块数和文件名。它本身不属于文件内容。
    if packet.kind == META:
        # 先检查文件名和块数是否合理，再创建临时文件。
        # 例如文件标为 1025 字节却只声明一块，解析时就会被拒绝。
        info = FileInfo.parse(packet.payload)
        # 如果 0 号 ACK 丢失，客户端会再次发送同一个头块。
        # 只有第一次收到头块才创建对象，重发时沿用已有进度。
        if state is None:
            state = sessions[key] = Transfer(out, packet.mode, info)
            # 记录头块声明的值。传完后可以和 SAVED 中的实际值对照。
            log("META", name=info.name, bytes=info.size, blocks=info.blocks)
            # 零字节文件的总块数也为零，若等待第 1 块就会永远等不到。
            if info.blocks == 0:
                state.save()  # 空文件没有 DATA，元数据一到就能完成。
        # 相同会话号不应对应两组文件信息。
        # 遇到冲突直接忽略，保留原来正在传输的内容。
        elif state.info != info or state.mode != packet.mode:
            return
        # 正常头块和完全相同的重复头块，在 L2 下都要回复 ACK 0。
        send_ack = state.mode == L2
    elif packet.kind == DATA:
        # 缺少头块时，不知道文件名和总长度，也无法确认末块。
        # L1 若把头块丢了，后续 DATA 即使到达，也无法写出目标文件。
        if state is None or state.mode != packet.mode:
            # 在日志里注明此时没有匹配的头块，和“收到重复块”区别开来。
            log("DATA", seq=packet.seq, written=False, reason="no matching META")
            return
        # 由当前会话决定是否写入、是否发 ACK，两个结果可能不同。
        send_ack = state.receive(packet)
    else:
        # 本程序只扮演文件接收端，收到 ACK 时无需再确认它。
        return

    # 按最近活动计算空闲时间，因此正常的慢速传输可以持续超过 120 秒。
    state.last_seen = time.monotonic()
    # 同一个出口负责发送头块确认、正常数据确认和重复块确认。
    # 若直接将 ACK 发往客户端，丢包实验就只能模拟去程丢包了。
    if send_ack:
        # 回复到信道的来源地址，让 ACK 也经过模拟信道。
        # 使用当前收到的块号构造 ACK，载荷为空。
        # 比如第 8 块迟到时，即便已经写到第 9 块，也只回复 ACK 8。
        sock.sendto(packet.ack().encode(), addr)


# 接收端长期运行，每轮实验都可以在同一端口等待一个新会话。
# 换客户端进程时仍要重启信道，它只记住第一个客户端的地址。
def serve(out, port):
    # 先建立输出目录。若目录无法创建，程序会在打印 READY 前报错。
    out.mkdir(parents=True, exist_ok=True)
    # 会话表存在内存中。重新启动服务端后，不能接着上一次的进度传。
    sessions = {}
    # AF_INET 使用 IPv4，SOCK_DGRAM 保持每个 UDP 数据报的边界。
    # 收到一个包就能单独解析，不必像处理 TCP 字节流那样寻找分隔符。
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        # 只绑定本机回环地址。端口要和信道配置的目标端口一致。
        sock.bind((HOST, port))
        # 1 秒只为让服务端定期醒来检查过期会话。
        # 客户端每次等待确认的 2 秒是另外一个计时器。
        sock.settimeout(1)
        # 自动测试等到 READY 才启动后面的进程，避免第一个包发得太早。
        log("READY", host=HOST, port=port)
        try:
            # 收包和更新状态按顺序执行。处理完当前包才会取下一个包，
            # 这样两个重复包到达时间再接近，后处理的包也能看到最新计数。
            while True:
                # 用单调时钟计算空闲时间，不受手动校准系统时间的影响。
                now = time.monotonic()
                # 遍历快照，允许在这次循环中从原字典移除多个过期会话。
                for key, state in list(sessions.items()):
                    if now - state.last_seen > IDLE_LIMIT:
                        # 未完成的传输需要清理临时文件，已完成的只需释放记录。
                        sessions.pop(key).close()
                try:
                    # 接收空间要能放下报头和数据。例如只给 1024 字节，
                    # 一份 1042 字节的完整报文就可能被截断，或触发系统错误。
                    # 同时取得来源地址，稍后回复 ACK 时还要用到。
                    raw, addr = sock.recvfrom(65535)
                except socket.timeout:
                    # 暂时没有数据就继续等，不能因为空闲一秒就把文件当成传完。
                    continue
                # 先检查标志、类型和载荷长度，再让报文接触文件处理逻辑。
                packet = decode(raw)
                if packet is None:
                    # 结构不对的报文不写入也不确认，等待发送方下一次尝试。
                    continue
                # 结构合法只是第一步，还要验证它是否属于当前传输。
                # 例如收到格式正确的旧会话报文，仍要按它自己的会话号分配。
                try:
                    handle(sock, out, sessions, packet, addr)
                # 这里捕获的是内容不符合约定的情况，例如文件名含目录跳转。
                except ValueError as exc:
                    log("REJECT", error=str(exc))
                # 文件操作和网络发送都可能抛出系统错误。
                # 记录具体错误，便于把本地故障和模拟信道中的丢包区分开。
                except OSError as exc:
                    # 磁盘写入失败后不再使用可能不完整的进度。
                    key = (addr, packet.session)
                    # 有时错误发生在临时文件刚创建之前，会话表里还没有对应记录。
                    if key in sessions:
                        sessions.pop(key).close()
                    log("ERROR", error=str(exc))
        # 正常退出或按 Ctrl+C 都会经过这里。强制终止进程时可能来不及清理。
        finally:
            for state in sessions.values():
                state.close()


# 手动实验可为每一组设置不同的输出目录，比较结果更方便。
# 例如先用 --out clean，再用 --out loss，原文件名就能保持一致。
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="接收发往本机的 UDP 文件")
    # 输出目录与发送端目录分开，有助于确认对比的是两个不同的文件。
    parser.add_argument("--out", type=Path, default=Path("received"), help="保存目录")
    # 9001 用来接收信道转发的数据，9000 留给信道自己监听。
    parser.add_argument("--port", type=int, default=9001, help="接收端口")
    args = parser.parse_args()
    # 端口 0 会要求系统临时分配端口，信道就找不到约定的位置了。
    if not 1 <= args.port <= 65535:
        parser.error("端口应为 1～65535")
    # 先启动接收端，看到 READY 后再启动 channel.py 和客户端。
    try:
        serve(args.out, args.port)
    # 按 Ctrl+C 时退出接收循环，下次实验可以重新绑定同一端口。
    except KeyboardInterrupt:
        print("服务器已停止。", flush=True)
