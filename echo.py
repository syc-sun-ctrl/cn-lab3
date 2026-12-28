"""T0 测试信道的来回两个方向。先 server，后 channel.py，最后 client。"""
# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
# T0 只发一条很短的消息，先排除文件读写和分块带来的影响。
# 打开三个终端，按下面的顺序运行，每条命令占一个终端。
# 第一步  python echo.py server
# 第二步  python channel.py
# 第三步  python echo.py client
# 先把 loss、dup 和 reorder 设成 0，方便核对来回的地址。
# 两个终端都应看到 hello，客户端最后应显示 PASS echo。
import argparse
import socket

# 同一个文件可以当发送端或接收端运行，角色由最后一个参数决定。
# 两个进程各有自己的 socket，不能共用服务器的监听端口。
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("role", choices=["server", "client"])
args = parser.parse_args()

# AF_INET 选 IPv4，SOCK_DGRAM 选 UDP 数据报。
# 这里不用调用 listen 和 accept，收到一个数据报就可以给它的来源回包。
# 两边各跑一次就结束，退出 with 时 socket 会自动关闭。
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    if args.role == "server":
        # 固定 9001 是为了让信道知道往哪转发。
        # 只在本机回环地址上监听，实验不需要连外网。
        s.bind(("127.0.0.1", 9001))
        # 启动脚本读到 READY 才会启动下一步。
        # 加上 flush 后，就算输出重定向到文件，脚本也能及时看到它。
        print("READY echo 127.0.0.1:9001", flush=True)
        # recvfrom 把内容和来源地址一起交给程序。
        # 这里看到的端口应该是 9000，因为 hello 刚从信道转过来。
        # 这个小测试只发 5 个字节，用 1024 字节的缓冲区就够了。
        data, addr = s.recvfrom(1024)
        print("RECV", data, "from", addr)
        # 把收到的原始字节发回 addr，让回包也走信道。
        # 直接发到客户端临时端口会绕过回程的丢包测试。
        s.sendto(data, addr)
        print("SENT", data, "to", addr)
    else:
        # 客户端只知道信道的地址。回包应当也来自同一个端口。
        peer = ("127.0.0.1", 9000)
        # 如果服务端没开或端口写错，最多等两秒就报错。
        # 这一步只检查能否收到回声，不做 L2 的超时重传。
        s.settimeout(2)
        # 第一次 sendto 时系统会给客户端分配空闲端口。
        # 信道记录这个来源，收到服务器的回包后才能找到客户端。
        s.sendto(b"hello", peer)
        data, addr = s.recvfrom(1024)
        print("RECV", data, "from", addr)
        # 只有消息内容和来源都对，才能证明来回都经过了信道。
        # 例如收到了 hello，但对方端口是 9001，就要检查有没有绕过 9000。
        if data != b"hello" or addr != peer:
            raise SystemExit("回声数据或来源不匹配")
        print("PASS echo")
