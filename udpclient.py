# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""用法：python udpclient.py test.txt --mode l2 --port 9000"""

# 客户端只和信道的端口通信。实验时先启动接收端，再启动信道。
# 第一次测试用 L1 看发出的顺序，第二次用 L2 对照每块的确认。
# 要看哪一块重发了，可以搜索日志里的 TIMEOUT，再找相同的 seq。
import argparse
import hashlib
import os
from pathlib import Path
import secrets
import socket
import time

# 两端共同使用 protocol.py，保证同一串字节能按同一格式解读。
# 其中 CHUNK 只算文件内容，报头还要额外占 18 字节。
# 一块 1024 字节的内容拼上报头后，交给 UDP 的就是 1042 字节。
from protocol import (CHUNK, DATA, HOST, L1, L2, META, FileInfo, Packet,
                      block_count, decode, log)

# 这里有两个不同的限制。一次发送最多等 2 秒。
# 如果连续收不到这个块的确认，最多允许再发 30 次。
# 限制只针对当前块。切换到下一个块时重新计数。
TIMEOUT = 2.0
MAX_RETRIES = 30


# 先把“发一块”单独写成函数，头块也能用同一套超时处理。
# 例如 0 号头块被丢弃后，L2 会继续发 0 号，文件内容还不会发出去。
def send_packet(sock, dest, packet):
    """返回本报文的重传次数。L2 在收到匹配的 ACK 前不会发送下一块。"""
    # 同一块的每次尝试都要使用相同的会话号和块号。
    # 在循环外把报文编码好，可以直接重发这串字节。
    raw = packet.encode()
    # 提前构造一份期望收到的 ACK，稍后和实际回包比较。
    # 例如发送第 8 块，只接受同一会话的 ACK 8，ACK 7 要忽略。
    expected = packet.ack()
    # attempt 从 0 开始，所以首次发送成功时重传次数为 0。
    # 日志中给人看的尝试次数从 1 起算，第 2 次尝试才是第 1 次重发。
    for attempt in range(MAX_RETRIES + 1):
        # sendto 成功只能说明本机接受了这份数据。
        # 即使下一步信道把它丢掉，这里也可以打印出 SEND。
        sock.sendto(raw, dest)
        log("SEND", seq=packet.seq, attempt=attempt + 1)
        if packet.mode == L1:
            # 不等 ACK。略微错开发包，减轻本机信道转发的瞬时压力。
            # 1 毫秒是发包间隔，实际休眠时间还受系统调度影响。
            # 这段时间客户端不会检查上一块有没有送达。
            time.sleep(0.001)
            # 因此 L1 的零重传只说明没有重试，是否完整要查接收端。
            return 0

        # 一次发送只给 2 秒。旧 ACK 或错误来源的包不能延长等待时间。
        # 用单调时钟计算剩余时间，系统日期和时刻的调整不会改变等待长度。
        # 只有外层真的重发一次，才会重新获得 2 秒的等待时间。
        deadline = time.monotonic() + TIMEOUT
        while True:
            # 例如已经等了 1.8 秒才收到一份旧 ACK，
            # 下一次接收还剩约 0.2 秒，不能重新等足 2 秒。
            remaining = deadline - time.monotonic()
            # 错误回包很多时，即使 recvfrom 一直有数据，也要按时退出。
            if remaining <= 0:
                break
            # settimeout 的单位为秒，作用于接下来这次阻塞接收。
            sock.settimeout(remaining)
            try:
                # 一次 recvfrom 取一个数据报，连同发包方地址一起返回。
                # 给足接收空间，避免只读到报文前半截。
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                # 本次等待结束，跳出的是内层接收循环，外层还可以重发。
                break
            # 回包要从信道端口来。解码后同时核对类型、模式、会话号和块号。
            # 损坏到无法解析的报文会解码为 None，也不能算作确认。
            if addr == dest and decode(data) == expected:
                log("ACK", seq=packet.seq)
                # 一旦匹配就返回，迟到的重复确认不会给这个块多计一次。
                return attempt
        # 单看超时无法判断哪边丢包。要对照 channel.log 的 DROP 记录。
        # 比如第一次 DATA 丢失，服务端就收不到这块。
        # 如果丢的是 ACK，服务端可能已写完它，下次只需要再回确认。
        log("TIMEOUT", seq=packet.seq, attempt=attempt + 1)
    # 连续尝试用尽后结束本次传输，否则将来会把缺块的文件当成成功。
    raise TimeoutError(f"第 {packet.seq} 块重传 {MAX_RETRIES} 次仍未确认")


def transfer(path, mode, port):
    # 默认目标是本机 9000。信道会转给监听 9001 的服务端。
    # 如果直接发往 9001，实验中设置的丢包和乱序就不会生效。
    dest = (HOST, port)
    # 同一个文件传两次也有不同的会话号，迟到的 ACK 不会串到下一次。
    # 这 8 个随机字节只标记一次传输。重发同一块时不能换会话号。
    session = secrets.token_bytes(8)
    # MD5 按文件内容累计，供实验结束后与接收文件作比较。
    # 报头、文件名和重发的副本都不算入文件内容。
    digest = hashlib.md5()
    # 用 rb 读原始字节，避免编码和换行转换影响文本大小。
    # 图片、ZIP 和文本因此可以共用同一段读文件的代码。
    # 同一次传输沿用一个 UDP 套接字，系统分配的源端口也就保持不变。
    with path.open("rb") as src, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        # 从已经打开的文件取得大小，单位是字节。
        # 例如含中文的文本不能用字符个数估算需要几块。
        size = os.fstat(src.fileno()).st_size
        # 块数向上取整。1024 字节正好一块，1025 字节需要两块。
        # 只发送文件名，接收端自己决定把文件存在哪个目录。
        info = FileInfo(size, block_count(size), path.name)
        # 0 号 META 先约定总长度和块数。接收方据此识别最后一块。
        # 如果文件刚好整除 1024，也不必再发送空块表示结束。
        header = Packet(META, mode, session, 0, info.encode())
        # 从准备发送头块开始计时，后续的磁盘读取和等待确认都算在内。
        start = time.perf_counter()
        retries = send_packet(sock, dest, header)
        # 把头块产生的重传另记下来，最后计算数据发送次数时要扣掉它。
        meta_retries = retries
        # 头块的 ACK 已经处理完，数据块的 ACK 这时才从零开始计数。
        acks = 0
        # 循环覆盖第 1 到第 N 块。空文件的 N 等于 0，只发送头块。
        for seq in range(1, info.blocks + 1):
            # 每次最多取一块，不必把整个文件都读进内存。
            data = src.read(CHUNK)
            # 最后一块可以短，但必须和头块预告的剩余长度一致。
            # 例如承诺传 1025 字节，第二块就应该恰好读到 1 字节。
            if len(data) != info.block_size(seq):
                raise OSError("文件大小在传输期间发生变化")
            # 摘要只更新一次。所有重试都发生在 send_packet 内部，
            # 所以同一块即使发了三次，也只会参与一次 MD5 计算。
            digest.update(data)
            retries += send_packet(sock, dest, Packet(DATA, mode, session, seq, data))
            # L2 能执行到这里，说明刚才那一块已经收到匹配的确认。
            # 因此每个数据块最多增加一个有效 ACK。
            if mode == L2:
                acks += 1
        # L1 在发送循环结束时停止计时，信道中可能还有未到的报文。
        # L2 则已经收到了最后的确认，两种模式的耗时含义有所不同。
        elapsed = time.perf_counter() - start

    # blocks 和 acks 只统计文件数据。0 号报文的确认单列，重传数含 0 号。
    # 比如 50 个数据块中有一个重发两次，头块也重发一次，
    # 那么 retries 为 3，sent_data 为 52，成功时数据 ACK 仍为 50。
    # 接收文件的 MD5 要另外查服务端的 SAVED 记录。
    log("RESULT", blocks=info.blocks, acks=acks, retries=retries,
        seconds=round(elapsed, 6), md5=digest.hexdigest(), name=info.name,
        meta_acks=int(mode == L2), bytes=size, sent_data=info.blocks + retries - meta_retries)


# 手动测试可用相同的输入文件分别运行两种模式。
# 每次重新启动客户端前也要重启信道，它会记住第一个客户端的端口。
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="通过 UDP 信道发送普通文件、图片或压缩包")
    # 目录需要先压成 ZIP。一次调用只传一个普通文件。
    parser.add_argument("file", type=Path, help="待发送的文件")
    # 命令行使用易读的 l1 和 l2，实际报头中用协议规定的数字。
    parser.add_argument("--mode", choices=("l1", "l2"), default="l2",
                        help="l1 直接发送，l2 等待确认并超时重传（默认）")
    # 这里填写信道监听端口。只改一端会导致发送目标和监听位置对不上。
    parser.add_argument("--port", type=int, default=9000, help="信道监听端口")
    args = parser.parse_args()
    # 先排除路径或端口写错的情况，避免把参数错误当成网络丢包。
    if not args.file.is_file() or not 1 <= args.port <= 65535:
        parser.error("请指定已有的普通文件和有效端口（1～65535）")
    try:
        transfer(args.file, L1 if args.mode == "l1" else L2, args.port)
    # 文件读写错误、报文参数错误或超过重试上限都会中止这次测试。
    # 退出码 1 让批量实验的运行器也能判断本次发送失败。
    except (OSError, ValueError) as exc:
        parser.exit(1, f"发送失败：{exc}\n")
