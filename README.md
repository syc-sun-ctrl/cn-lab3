# 实验 3　UDP socket 文件传输

L1 发完一块就接着发，server 收到哪块就写哪块。L2 每发一块都要等 ACK，等了 2 秒还没收到就再发一次。用同一份文件试一下丢包和乱序，就能看出两种写法的区别。

## 跑完整个实验

用 Python 3.9 或更新的版本，不用装其他库。在项目目录打开终端，先确认本机的 UDP 端口 9000、9001 和 9010 没被占用。

```text
python run_lab.py
```

程序会生成两份文本、一张 PNG 图片和一个 ZIP 压缩包，跑完把结果放进 `run-年月日-时分秒` 目录。先看 `summary.json`，再到对应的小目录里对照日志。

- `client.log` 里查 `TIMEOUT`，看哪一块重发了。
- `channel.log` 里查 `DROP`，看丢的是 DATA 还是 ACK。
- `server.log` 里查同一个块号。比如同一块出现两次，`written` 先是 `true`，后是 `false`，说明只写了一次。

L1 丢包时可能少一块，乱序时文件大小可能没变，内容却变了。这两组都可能看到 `equal=False`。L2 收到重复块会再回 ACK，文件里不会多写一份。

实验用学号作随机种子。公开版的 `channel.py` 把 `seed` 留为 0，可以在同目录的 `seed.txt` 里只写一行学号。要临时换个种子，运行 `python run_lab.py --seed 12345`。学号和运行日志留在本机。

## 分开跑

每组命令按顺序在三个终端里运行，一行一个终端。换客户端前先用 Ctrl+C 停掉 `channel.py`，再重新启动它。信道记着上一个客户端的端口，不重开的话，ACK 会发回原来的端口。

### T0 回声测试

```text
python echo.py server
python channel.py
python echo.py client
```

client 从 9000 收到 `b'hello'` 就跑通了。接着做文件传输时，先停掉回声服务和信道。

### T2 到 T4 传文本

```text
python udpserver.py --out received
python channel.py
python udpclient.py README.md --mode l2
```

上面用 README.md 试传。做 T2 时换成 64 KiB 的文本，模式改成 `--mode l1`。做 T3 时换成 50 KiB 的文本，用 `--mode l2`。两次都用默认的无丢包信道。收到的文件在 `received` 里，重名会自动加序号。

T4 还是用 50 KiB 的文本，第二个终端按下面的表换参数。

| 要试的情况 | 信道命令 |
| --- | --- |
| 丢包 | `python channel.py --loss 0.05` |
| 乱序 | `python channel.py --reorder 0.2` |
| 两项都开 | `python channel.py --loss 0.05 --reorder 0.2` |
| 只丢一次第 50 块的 ACK | `python channel.py --drop-ack-once 50` |

每块最多 1024 字节，所以 50 KiB 正好是 50 块。最后一行用来观察末块的 ACK 丢了以后，server 会收到几次第 50 块。自动运行时这组记录放在 `T4_last_ack`。

手动测试也可以直接改 `channel.py` 开头的 `loss`、`delay`、`reorder` 和 `dup`，重启后看 `READY` 那行。`run_lab.py` 跑 T4 用的是 `T4_LOSS` 和 `T4_REORDER`。

### T5 传图片、压缩包和两个客户端互传

L3 和 L4 沿用上面的三条命令，把 README.md 换成图片或压缩包，模式用 `--mode l2`。文件按二进制读写。核对 MD5 时，PowerShell 里可以用 `Get-FileHash -Algorithm MD5 README.md,received/README.md`，把两个路径换成实际文件。

L5 单独用 9010，不用开 `channel.py`。等 bob 注册好，再让 alice 发送。

```text
python l5.py server
python l5.py receive bob --out inbox
python l5.py send alice bob README.md
```

收到的文件在 `inbox` 里。这个目录要支持硬链接，比如 Windows 的 NTFS。bob 遇到同名文件会拒绝覆盖。

## 报文格式

`protocol.py` 用 `!2sBB8sIH` 打包 18 字节的报头，依次放标志、类型、模式、会话号、块号和载荷长度。0 号块放文件大小、总块数和文件名，文件内容从第 1 块开始。ACK 带回会话号和块号。

统计里 `blocks` 和 `acks` 只算数据块，`sent_data` 包括重复发送的次数。0 号块的确认单独记在 `meta_acks`，重发 0 号块也会算进 `retries`。L1 计时到发完，L2 计时到最后一个 ACK 回来。
