"""T0 测试信道的来回两个方向。先 server，后 channel.py，最后 client。"""
# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
# T0 先单独试 hello。
# 三个终端，按这个顺序开
# 1. python echo.py server
# 2. python channel.py
# 3. python echo.py client
# 发出   client → 9000 → 9001
# 返回   client ← 9000 ← 9001
import argparse
import socket

# 收和发都写在这个文件里。
# 最后一个参数选 server 或 client。
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("role", choices=["server", "client"])
args = parser.parse_args()

# IPv4，UDP。
# 用 sendto 和 recvfrom 就行，不用先连。
# 这儿只收发一次，跑完就退出。
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    if args.role == "server":
        # 9001 留给 server。
        # 只在本机测，用 127.0.0.1。
        s.bind(("127.0.0.1", 9001))
        # 先绑好端口，再让 run_lab 启动信道。
        # 输出写进日志，READY 要马上刷出来。
        print("READY echo 127.0.0.1:9001", flush=True)
        # data 是收到的 5 个字节。
        # addr 里是 IP 和端口。
        # 经过信道，server 看到的来源端口是 9000。
        data, addr = s.recvfrom(1024)
        print("RECV", data, "from", addr)
        # 收到什么就回什么。
        # 回给 addr，还要经过一次信道。
        s.sendto(data, addr)
        print("SENT", data, "to", addr)
    else:
        # 发给 9000，发到 9001 就绕过信道了。
        peer = ("127.0.0.1", 9000)
        # 等两秒，没回声就超时。
        # T0 只测通不通，先不重发。
        s.settimeout(2)
        # client 没有 bind，第一次发送时系统分端口。
        # 信道靠这个端口把 hello 发回来。
        s.sendto(b"hello", peer)
        data, addr = s.recvfrom(1024)
        print("RECV", data, "from", addr)
        # 内容和地址一起对。
        # 正常结果是从 9000 收到原来的 hello。
        if data != b"hello" or addr != peer:
            raise SystemExit("回声数据或来源不匹配")
        print("PASS echo")
