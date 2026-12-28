"""T0 测试信道的来回两个方向。先 server，后 channel.py，最后 client。"""
# 项目地址：https://github.com/syc-sun-ctrl/cn-lab3
import argparse
import socket

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("role", choices=["server", "client"])
args = parser.parse_args()

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
    if args.role == "server":
        s.bind(("127.0.0.1", 9001))
        print("READY echo 127.0.0.1:9001", flush=True)
        data, addr = s.recvfrom(1024)
        print("RECV", data, "from", addr)
        s.sendto(data, addr)
        print("SENT", data, "to", addr)
    else:
        # 客户端只知道信道的地址。回包应当也来自同一个端口。
        peer = ("127.0.0.1", 9000)
        s.settimeout(2)
        s.sendto(b"hello", peer)
        data, addr = s.recvfrom(1024)
        print("RECV", data, "from", addr)
        if data != b"hello" or addr != peer:
            raise SystemExit("回声数据或来源不匹配")
        print("PASS echo")
