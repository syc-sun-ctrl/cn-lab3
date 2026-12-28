# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
"""L5 选做：两个本机 UDP 客户端借助同一台服务器互传文件。"""
# 运行时开三个终端，先启动中转服务，再让 bob 等待，最后由 alice 发送。
# python l5.py server
# python l5.py receive bob --out inbox
# python l5.py send alice bob sample.bin
# 再次使用同名样本时换一个输出目录，以免碰到已有文件。
# 本例只用标准库。argparse 区分三个角色，socket 负责 UDP 收发。
import argparse
# 这里用 MD5 比对实验前后的文件内容，不能据此鉴定发送者身份。
import hashlib
import os
import re
# 随机数用于给不同轮次的传输编号，防止上一轮的确认被误用。
import secrets
import socket
# struct 约定数字占几字节、按什么顺序排列，双方无需解析文本数字。
import struct
# 临时文件用于隔离未接收完整的内容。
import tempfile
# 超时按经过的时间计算，不依赖电脑显示的日期或时钟。
import time
from pathlib import Path, PureWindowsPath

# 一份 1500 字节文件的典型发送顺序如下。
# alice → bob   M0 携带文件大小和名称。
# alice → bob   D1 装 1024 字节，D2 装余下的 476 字节。
# alice → bob   F3 装文件摘要，要求对方核对。
# bob → alice   每收到并处理好一条，就回一条同序号的 A。
# 这几步都经过中转端。上一步未获确认，发送端就不能发下一步。
# 报头依次为标志、类型、源昵称、目的昵称、传输 ID、序号。其余字节就是负载。
# ! 代表网络字节序。固定头长为 2 + 1 + 16 + 16 + 8 + 4 = 47 字节。
# 2s 留给固定标志，c 表示一个字节的消息类型。
# 两个 16s 留给昵称，Q 和 I 分别是 64 位传输 ID 和 32 位序号。
# 读日志时，可以把三个进程的动作按一个块串起来。
# ① alice 把 D1 发往服务器，报头目的昵称写 bob。
# ② 服务器按注册表找到 bob，在自己的日志里记下 D 1。
# ③ bob 收到 D1，写入临时文件，发送 A1 给服务器。
# ④ 服务器根据 A1 的目的昵称转发给 alice，日志出现 A 1。
# ⑤ alice 收到 A1 才能发 D2。检查顺序时以序号为准，不要只看打印时间。
HEADER = struct.Struct("!2sc16s16sQI")
# M 报文的负载先放 8 字节无符号数，表示文件字节数，后接文件名。
SIZE = struct.Struct("!Q")
# 每个完整的 D 报文占 47 + 1024 字节，不含 UDP 和 IP 首部。
BLOCK = 1024
# 重传的等待单位是秒，收到有效确认后不需要等满这段时间。
TIMEOUT = 2
# 昵称限 ASCII，保证一个字符就是一个字节，避免打包时被截断。
NAME = re.compile(r"[a-zA-Z0-9_-]{1,16}")


# 所有消息共用相同的头。通过类型区别注册、文件数据、确认和报错。
# 例如确认第 2 块时，kind 为 b"A"，seq 为 2，payload 留空。
def pack(kind, src, dst, sid, seq, payload=b""):
    # U5 让接收方识别本实验的格式。昵称不满 16 字节时 struct 自动补零。
    return HEADER.pack(b"U5", kind, src.encode(), dst.encode(), sid, seq) + payload


# UDP 一次接收一个数据报，报文边界已经确定，无须另找分隔符。
def unpack(raw):
    # unpack_from 只读取定长头。字节不够会抛出 struct.error。
    flag, kind, src, dst, sid, seq = HEADER.unpack_from(raw)
    # 去掉定长字段末尾的零字节，才能把昵称用作注册表中的键。
    src = src.rstrip(b"\0").decode("ascii")
    dst = dst.rstrip(b"\0").decode("ascii")
    # 成功拆出字段也不意味着内容合法，两个昵称都要完整匹配规则。
    if flag != b"U5" or not NAME.fullmatch(src) or not NAME.fullmatch(dst):
        raise ValueError("报头无效")
    # 切片从第 47 个字节偏移处开始，保留所有负载，二进制零字节也不例外。
    return kind, src, dst, sid, seq, raw[HEADER.size:]


# 一、服务器在一个端口上收发，客户端可以使用不同的临时端口。
# 例如 bob 从本机 53000 端口注册，发给 bob 的数据就转到这个端口。
# 本例只用于本机实验，注册不带密码，昵称也不提供身份认证。
def relay(sock, address):
    # 注册表只在内存中保存。服务器既不写文件，也不代替接收端确认数据。
    # 先绑定地址，保证客户端总能在约定的端口找到服务器。
    # 启动次序有影响。假如 alice 先上线，bob 还没有注册，首条 M 就无法转发。
    # 如果 bob 及时加入，之后重发的 M 仍有机会到达。
    # 中转端不保留离线消息，所以接收端上线并不会自动补发原来的 M。
    sock.bind(address)
    # 字典保存 昵称 → (IP, 端口)。服务重启后，双方都要重新注册。
    users = {}
    # flush 让日志立即可见，便于按 READY 的先后顺序启动各进程。
    print(f"READY relay {address[0]}:{address[1]}", flush=True)
    # 一个循环同时处理正向数据和反向确认，不需要另开回包端口。
    while True:
        try:
            # addr 来自系统，是发来本次 UDP 数据报的套接字地址。
            raw, addr = sock.recvfrom(65535)
        except ConnectionResetError:
            # Windows 会把已退出客户端的端口不可达消息交给 recvfrom。
            # 单个客户端离线不应使其余客户端的中转服务停止。
            continue
        try:
            # 中转只需要头部做寻址。下划线表示在这里不分析文件内容。
            kind, src, dst, sid, seq, _ = unpack(raw)
        # 短报头、编码错误或非法昵称都可能让解析失败。
        except (ValueError, struct.error):
            # 无法可靠识别来件时丢弃这一包，继续等下一包。
            continue
        # R 是注册请求。它由服务器本身处理，只有注册的确认由服务器产生。
        if kind == b"R":
            # 同一昵称重新注册会替换旧地址，因此同时在线的两端要用不同昵称。
            users[src] = addr
            # 注册成功的 A 沿原地址返回，照抄本轮 ID 和序号供客户端核对。
            sock.sendto(pack(b"A", "relay", src, sid, seq), addr)
            # 可在日志中观察两个客户端实际分配到的端口是否不同。
            print(f"REGISTER {src} {addr}", flush=True)
        # 普通报文必须来自该昵称登记的地址，且收件人已上线。
        # 找不到收件人就不转发；发送方等不到确认，会按超时规则重新发送。
        elif users.get(src) == addr and dst in users:
            # 原样转发保留源昵称。接收方据此把 A 或 E 发给原来的发送者。
            sock.sendto(raw, users[dst])
            # 日志中的 FORWARD 表示服务器尝试发出，只有对端确认才能表明已处理。
            print(f"FORWARD {src} -> {dst} {kind.decode('ascii', 'replace')} {seq}", flush=True)


# 二、两种等待都用这个函数。发送方等确认，接收方等下一条消息。
def read_until(sock, deadline):
    # 对一次等待设置总时限，防止无关报文不断重置超时。
    while True:
        # monotonic 适合计算间隔。deadline 和当前时刻必须使用同一把时钟。
        # 例如已等 1.7 秒后收到坏包，2 秒的期限就只剩 0.3 秒。
        left = deadline - time.monotonic()
        # 若已过期就直接报超时，避免给套接字设置负的等待时间。
        if left <= 0:
            raise socket.timeout
        # recv 在剩余时间内仍收不到数据，也会抛出 socket.timeout。
        sock.settimeout(left)
        # 客户端已指定中转端地址，因此这里不再向调用者返回来源端口。
        raw = sock.recv(65535)
        try:
            # 这里仅检查格式，是否属于当前传输由具体的收发逻辑判断。
            return unpack(raw)
        except (ValueError, struct.error):
            # 解析失败的报文不计入进度，仍然沿用原来的截止时刻。
            continue


# 三、这段停等逻辑既可发 R 给服务器，也可发 M、D、F 给另一个客户端。
# 对注册来说 peer 是 relay。对数据块来说 peer 是收件人的昵称。
# 看一个迟到确认的例子。第一次发 D1 后到达时限，第二次 D1 已发出。
# 这时第一份 A1 才到，仍然可以采用，因为两次 D1 的内容完全一致。
# 若另一份 A1 在等待 D2 时才到，就会被序号检查过滤掉。
def send_wait(sock, kind, me, peer, sid, seq, data=b""):
    # 停等方式。只有会话、方向和序号全都吻合的 ACK 才算数。
    # 在循环外组装一次即可。重发的内容、传输 ID、序号都必须保持原样。
    packet = pack(kind, me, peer, sid, seq, data)
    # 一共最多发五次，包括首次发送，所以最多重传四次。
    for attempt in range(5):
        # attempt 从 0 开始，日志只在首次发送以后的尝试中打印。
        if attempt:
            print(f"RETRY seq={seq} attempt={attempt}", flush=True)
        # sock 的网络目的地址始终是中转服务器，最终收件人写在报头里。
        sock.send(packet)
        # 每次真正发出报文后重新计时，后面的无关回包不延长这次时限。
        deadline = time.monotonic() + TIMEOUT
        # 外层决定发几次，内层决定这一次收到的回包能否采用。
        while True:
            try:
                # 回包中 num 指被确认的序号，msg 仅在报错时需要阅读。
                reply, src, dst, transfer, num, msg = read_until(sock, deadline)
            # 超时有两种常见原因，原包没到，或回来的确认没到。
            # 发送方无法区分这两种情况，处理方式都是重发原包。
            except socket.timeout:
                # break 仅退出内层等待，外层仍有机会继续发送。
                break
            # 例如此刻等 D2 的确认，迟来的 A1 不能让发送方跳过 D2。
            # 即使序号恰好相同，另一轮传输的 ID 不同，也不能接受。
            if (src, dst, transfer, num) != (peer, me, sid, seq):
                # 忽略不相符的回包后，保留本轮剩余的等待时间。
                continue
            # E 是对方明确报告失败，如同名文件已存在，继续重发并不能解决。
            if reply == b"E":
                # 出错信息按 UTF-8 传递，遇到无效字节时用替代字符显示。
                raise ValueError(msg.decode("utf-8", "replace"))
            # 正确的 A 才能解除等待。其他类型的同序号消息不能当作确认。
            if reply == b"A":
                return
    # 五次均未成功就向上层报错。没有确认也可能是回程丢包，不能断定文件一定没到。
    raise TimeoutError(f"序号 {seq} 未收到确认，请检查对方是否已经注册")


# 四、发送过程将文件拆成元数据、数据块和结束消息三部分。
# 可以用整块和非整块的文件各试一次，观察结束消息的编号。
# 文件有 2048 字节时，数据块为 1024、1024，结束消息编号为 3。
# 文件有 2049 字节时，数据块为 1024、1024、1，结束消息编号为 4。
# 在本实验中，按大小计算块数的公式是 (size + BLOCK - 1) // BLOCK。
def send_file(sock, me, peer, path):
    # 每次传文件取一个新 ID，即使连续两次传的名字相同也能区分。
    sid = secrets.randbits(64)
    # 按块更新同一个摘要对象，无须一次把整个文件读进内存。
    digest = hashlib.md5()
    # 二进制读取不会改动换行符，文本、图片和压缩包可走同一套流程。
    with path.open("rb") as f:
        # 直接从已打开的文件取得大小。实验期间应保持源文件不变。
        size = os.fstat(f.fileno()).st_size
        # 只发送基本名，例如 sample.bin，接收目录由 bob 自己指定。
        # 文件名采用 UTF-8，中文也能还原，长度由这一数据报剩余字节决定。
        meta = SIZE.pack(size) + path.name.encode("utf-8")
        # 序号 0 留给 M。接收者同意接收并创建临时文件后才会回 A0。
        send_wait(sock, b"M", me, peer, sid, 0, meta)
        # 第一块从 1 编号。空文件没有数据块，所以下一条消息直接是 F1。
        seq = 1
        # 读取到末尾时得到空字节串，循环自然结束，整块结尾也不必补空块。
        while chunk := f.read(BLOCK):
            # 等到当前块的确认才向下执行，故同一时间最多一块在等确认。
            send_wait(sock, b"D", me, peer, sid, seq, chunk)
            # 重试发生在 send_wait 内部，同一块只会被计入摘要一次。
            digest.update(chunk)
            # 发送完 N 个数据块后，seq 恰为 N + 1，留给 F。
            seq += 1
    # F 携带整个文件的 MD5。接收端校验并保存后，才回应这条报文。
    # digest() 生成 16 字节原始值，比打印出来的 32 个十六进制字符短。
    send_wait(sock, b"F", me, peer, sid, seq, digest.digest())
    # 只有收到 F 对应的确认才出现 SENT。统计块数不含 M 和 F。
    print(f"SENT {path.name} bytes={size} blocks={seq-1} md5={digest.hexdigest()}", flush=True)


# 五、文件名来自其他进程，接收端应独立检查。
# 例如 ../a.txt 含路径分隔符，若直接拼接就可能写到输出目录以外。
def filename(data):
    # UTF-8 解码失败也会触发接收方的错误处理。
    name = data.decode("utf-8")
    # Windows 对尾部空格、点及设备名有特殊处理，应避免产生有歧义的名字。
    # 斜杠、反斜杠和冒号等也不能出现在这里，拒绝盘符或目录路径。
    # PureWindowsPath 还可识别 CON、NUL 等保留名。
    if (not name or len(name) > 255 or name.endswith((" ", "."))
            or re.search(r'[<>:"/\\|?*\x00-\x1f]', name)
            or PureWindowsPath(name).is_reserved()):
        raise ValueError("文件名不合法，只接受单个普通文件名")
    # 所有检查都通过后，调用者才能把这个名字接到本地目录后面。
    return name


# 六、接收方用三个量记录进度。
# active 指明正在和谁传哪一个文件，expected 指明下一条应到的序号。
# remaining 只记录文件还差的字节数，不包括报头、文件名或摘要。
# 以 1500 字节文件为例，跟踪正常路径上的三个检查点。
# 处理 M0 后，expected 为 1，remaining 为 1500。
# 处理 D1 后，expected 为 2，remaining 为 476。
# 处理 D2 后，expected 为 3，remaining 为 0，此时文件还没有正式命名。
# 若此时发来另一个 D 而非 F，接收方会拒绝，并在退出时清理临时文件。
def receive_file(sock, me, out):
    # 一次只接收一个会话。临时文件和目标文件同目录，失败时清理临时文件。
    # 目录可以事先存在，里面的文件仍然受到同名保护。
    out.mkdir(parents=True, exist_ok=True)
    # 走到这里已完成注册，看到这行后即可启动发送端。
    print(f"READY receive {me}", flush=True)
    # tmp 记临时路径，f 记已打开的文件。尚未收到 M 时两个都不存在。
    tmp = None
    f = None
    # 接收方单独计算摘要，在 F 到来时再与发送方对照。
    digest = hashlib.md5()
    # 只有 0 号元数据能开始一轮传输。
    expected = 0
    # 等到第一条合法的 M 才能确定对方昵称和此次传输 ID。
    active = None
    # 文件落盘后进入短暂的补确认阶段，此时不再写新内容。
    finished = False
    # 首次等待最长两分钟。每次接纳新报文后会更新这个期限。
    deadline = time.monotonic() + 120
    try:
        while True:
            try:
                # 收件人为 me 的消息也可能来自其他传输，随后还要检查会话。
                kind, src, dst, sid, seq, data = read_until(sock, deadline)
            # 这里的超时含义取决于文件是否已经保存。
            except socket.timeout:
                if finished:
                    # 补确认时间结束，可以正常退出。
                    return
                # 若还差数据或未收到 F，超时就按失败结束，临时文件交给 finally 清理。
                raise TimeoutError("等待文件超时")
            # 文件接收流程只处理元数据、文件块和结束标记，忽略无关消息。
            if dst != me or kind not in (b"M", b"D", b"F"):
                continue
            # 尚未锁定会话时，不允许直接用数据块开头。
            if active is None:
                if kind != b"M" or seq != 0:
                    # 至少要先知道文件长度，才能判断最后一块该有多大。
                    continue
                # 用二元组锁定本次传输，避免另一个客户端的数据混入同一文件。
                active = (src, sid)
            # 停等模式无需缓存更大的序号。缺少前一块时，不能提前确认后面的块。
            if active != (src, sid) or seq > expected:
                continue

            # 例如刚写完 D1，expected 已变为 2。假如 A1 丢失，发送方又会发 D1。
            # 如果 ACK 丢失，会再次收到旧序号。只补回 ACK，不能把同一块写两遍。
            if seq < expected:
                # 补发的是 A1，对应旧块本身，不能回 A2。
                sock.send(pack(b"A", me, src, sid, seq))
                # 可对照发送方的 RETRY 和这里的 DUP 日志，检查是否重复落盘。
                print(f"DUP seq={seq} written=0", flush=True)
                # 直接回到循环，既不更新摘要，也不增加 expected。
                continue
            # 检查旧序号在前，判断完成在后，因此重发的 F 仍能得到确认。
            if finished:
                continue
            # 现在 seq 恰好等于 expected。按阶段判断报文类型和内容。
            try:
                # 第一阶段接收 M。先确定要写入的目标，再允许发送方发文件内容。
                if expected == 0:
                    # unpack_from 返回元组，即使只有一个长度值，也用逗号解出这个值。
                    size, = SIZE.unpack_from(data)
                    # 前 8 字节已经读过，后面的字节才属于文件名。
                    target = out / filename(data[SIZE.size:])
                    # 早一点查重能免去一次注定无法保存的传输。
                    if target.exists():
                        raise FileExistsError("同名文件已存在，拒绝覆盖")
                    # 临时文件采用系统分配的唯一名字，不把传输中的部分内容暴露为成品。
                    # delete=False 允许关闭文件后再给它建立正式名称，最后统一清理。
                    f = tempfile.NamedTemporaryFile(dir=out, delete=False)
                    tmp = Path(f.name)
                    # 若大小为 0，下面的数据阶段自动跳过，直接等待 F。
                    remaining = size
                # 第二阶段接收 D。只要剩余长度为正，就还不能结束。
                elif remaining:
                    # 除最后一块外每块都应刚好 1024 字节。
                    # 例如剩 476 字节时，少一个或多一个字节都视为错误。
                    if kind != b"D" or len(data) != min(BLOCK, remaining):
                        raise ValueError("数据块类型或长度错误")
                    # 接受的块已经按顺序到达，直接在当前位置续写，不需要跳转偏移。
                    f.write(data)
                    # 摘要只覆盖实际文件字节，算法和发送方一致。
                    digest.update(data)
                    # 按实际写入的长度扣减，不能一律减去 1024。
                    remaining -= len(data)
                # 第三阶段已经收够声明的字节数，仍需核对结束消息。
                else:
                    # 同样的字节数也可能对应不同的内容，因此要比较两端的摘要。
                    if kind != b"F" or data != digest.digest():
                        raise ValueError("结束报文缺失或 MD5 不一致")
                    # 关闭文件使缓冲区内容写出，随后才能对完整文件执行保存操作。
                    f.close()
                    # 硬链接只会创建新名称，即使此时出现同名文件也不会覆盖。
                    # 此处要求同一文件系统支持硬链接，例如 NTFS。
                    # 成功后，临时名和正式名指向同一份数据，删除临时名不会移除正式文件。
                    os.link(tmp, target)
                    # 只有建立正式名称成功后，才能把状态改为已完成。
                    finished = True
                    # 可比较两端的字节数、数据块数和 32 个十六进制字符组成的摘要。
                    print(f"SAVED {target.name} bytes={size} blocks={seq-1} md5={digest.hexdigest()}", flush=True)
            # 无效文件名、磁盘错误及报文过短都会进入该分支。
            except (OSError, ValueError, struct.error) as exc:
                # 将错误信息与出错报文的序号一起回传，让发送者停止等待。
                sock.send(pack(b"E", me, src, sid, seq, str(exc).encode("utf-8")))
                # 重新抛出异常，保留本地失败原因，并确保不会执行成功确认。
                raise
            # 三个阶段共用这一段逻辑。每成功处理一条新报文，期望序号前进一步。
            expected += 1
            # A 中填的是已处理的 seq，区别于下一条要收的 expected。
            sock.send(pack(b"A", me, src, sid, seq))
            # 最后一次 ACK 也可能丢失，保留一个重传周期再退出。
            # 等 2.5 秒的用意是覆盖第一次 2 秒超时重传，不能保证应对连续丢失。
            deadline = time.monotonic() + (TIMEOUT + 0.5 if finished else 120)
    # 无论成功、失败还是用户中断，只要退出接收循环，就尝试释放文件资源。
    finally:
        if f is not None:
            # 在 Windows 下应先关闭句柄，之后才可删除临时文件。
            f.close()
        if tmp is not None:
            # 只删除本轮生成的临时名字。目标同名冲突时，原有文件保持原状。
            tmp.unlink(missing_ok=True)


# 七、三个角色共用协议格式，启动参数决定当前进程的职责。
# 排查失败时，先看中转终端是否出现两个不同的 REGISTER。
# 只有一条时，可先检查两个终端是否把 --port 设置成了同一个数。
# 有 FORWARD 却没有 SENT 时，再对照接收端的 SAVED 和报错信息。
# 若接收端已经保存，先检查文件摘要，以免误把最后确认丢失当成文件丢失。
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    # 子命令必选，少写参数时由 argparse 显示用法。
    commands = parser.add_subparsers(dest="role", required=True)
    for role in ("server", "receive", "send"):
        cmd = commands.add_parser(role)
        # 9010 与前面实验的 9000、9001 相互独立。改端口时三个终端要一致。
        cmd.add_argument("--port", type=int, default=9010)
        # 只有客户端选昵称，服务器已预留 relay 这个名字。
        if role != "server":
            cmd.add_argument("name")
        if role == "receive":
            # 省略 --out 时保存到当前工作目录下的 inbox。
            cmd.add_argument("--out", type=Path, default=Path("inbox"))
        if role == "send":
            # send 后依次给出自己的昵称、对方昵称、要发送的本地路径。
            cmd.add_argument("peer")
            cmd.add_argument("file", type=Path)
    args = parser.parse_args()
    # 回环地址只用于这台机器，多台机器不能靠这个地址互传。
    address = ("127.0.0.1", args.port)
    # AF_INET 表示 IPv4，SOCK_DGRAM 选用 UDP 数据报套接字。
    # with 在结束或发生异常时关闭套接字。
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        if args.role == "server":
            # 服务器负责等待注册和转发，不执行下面的客户端步骤。
            return relay(sock, address)
        # 接收命令没有 peer 参数，用 getattr 提供默认值即可共用昵称检查。
        for name in (args.name, getattr(args, "peer", args.name)):
            if not NAME.fullmatch(name) or name == "relay":
                parser.error("昵称需为 1–16 个英文字母、数字、下划线或短横线，不能使用 relay")
        # 两个客户端使用同名会让注册表中的旧地址被替换，应在注册前发现。
        if args.role == "send" and args.name == args.peer:
            parser.error("两个客户端必须使用不同昵称")
        # UDP connect 限定对端为中转服务器，不会建立 TCP 连接。
        # 操作系统为客户端分配本地端口，后续注册和数据收发都要复用这个端口。
        sock.connect(address)
        # 两个客户端都先发送 R 并等 A。注册和后续文件传输各用独立的 ID。
        send_wait(sock, b"R", args.name, "relay", secrets.randbits(64), 0)
        if args.role == "receive":
            # 接收端一次收一个文件，若要接收下一份，需要再次运行 receive。
            receive_file(sock, args.name, args.out)
        else:
            # 发送端虽然指定了对方的昵称，数据报仍旧交给中转端。
            send_file(sock, args.name, args.peer, args.file)


# 仅在直接运行脚本时启动。导入模块检查报文格式不会占用端口。
if __name__ == "__main__":
    try:
        main()
    # 持续运行的服务器可在所在终端按 Ctrl+C 停止。
    except KeyboardInterrupt:
        pass
    # 统一输出简短错误原因，并以非零退出状态提示本次运行失败。
    except (OSError, ValueError, struct.error) as error:
        raise SystemExit(f"L5 错误：{error}") from None
