# 实验 3　UDP socket 文件传输

实验比较按到达顺序写文件的 L1 和逐块等待确认的 L2。在同一份文本上改变丢包率和乱序率，用两端 MD5、实际写入次数和逐字节比较检验结果。L3 和 L4 沿用 L2，L5 单独运行中转服务器。

## 一次跑完

使用 Python 3.9 或更高版本，只用标准库。在项目目录打开终端，确认本机 UDP 端口 9000、9001、9010 空闲。

```text
python run_lab.py
```

运行器自动生成 50 KiB 和 64 KiB 文本、PNG 和 ZIP，启动独立进程并回收。每次产生一个新的 `run-年月日-时分秒` 目录。也可以用 `python run_lab.py --seed 12345 --out trial01` 指定种子和未使用的输出目录。提交包已经在 channel.py 开头填好学号。公开版把 seed 留为 0，可在自己电脑上改成学号，也可以写到同目录的 seed.txt。命令行参数优先，其次是文件开头的非零种子，最后才会读本机的种子文件。请勿把学号和实测日志传到公开仓库。

先查看 `summary.json`。每组的 `client.log`、`channel.log`、`server.log` 分别记录发送、信道事件和接收写入。L5 的日志按客户端昵称和中转端命名。故障实验采用相同的初始随机种子，但双向 ACK 会消耗随机数，L1 和 L2 丢失的包可能不同。L1 故障对照出现 `equal=False` 是可观察结果。未收齐的文件只保留为临时文件，正常接收时才改名。重复启动实验时使用新的输出目录。

## 修改信道设置

按讲义手动修改 channel.py 开头的 loss、delay、reorder、dup 和 seed。每改一次都要先重启信道，看 READY 那一行的值是否正确。做 T2、T3 时四个开关都设为 0。做 T4 时先只把 loss 设为 0.05，再恢复 loss 为 0，单独把 reorder 设为 0.2。

run_lab.py 每组从无丢包、无延迟开始，按组使用 channel.py 顶部的 T4_LOSS 和 T4_REORDER。单独丢末块 ACK 是附加对照，只在 T4_last_ack 这组启用。计时和 L1 乱序的先后可能随进程调度变化，验收以实际日志为准。

## 手动运行

T0 在三个终端按顺序执行以下各行。客户端应当从 9000 收到 `b'hello'`。测试结束后用 Ctrl+C 停掉信道。

```text
python echo.py server
python channel.py
python echo.py client
```

T2 至 T5 的 L4 也分别使用三个终端。将最后一行的文件名换成要传的文件，或直接用项目自带的 README 测试。

```text
python udpserver.py --out received
python channel.py --loss 0.05
python udpclient.py README.md --mode l2
```

信道只记录第一个客户端的地址。**每次换客户端进程，都要先停止并重新启动信道**，接收端可保持运行。为避免覆盖文件，接收端会给重名文件自动加序号。Windows 可用 `Get-FileHash -Algorithm MD5 README.md,received/README.md` 对照原件与接收文件。

| 场景 | 信道参数 | 客户端和检查重点 |
| --- | --- | --- |
| T2 | 默认 | `--mode l1` 传 64 KiB，按到达顺序写入 |
| T3 | 默认 | `--mode l2` 传 50 KiB，每块等待对应 ACK |
| T4 | `--loss 0.05` | 比较两种模式的缺块、超时和重复写入 |
| T4 | `--reorder 0.2` | 比较两种模式的到达序列，额外延迟 30～120 ms |
| T4 | `--loss 0.05 --reorder 0.2` | 观察丢包与延迟叠加 |
| T4 定点对照 | `--drop-ack-once 50` | 给 50 块的文件专门丢一次末块 ACK |
| L3、L4 | 默认 | `--mode l2` 直接传图片和 ZIP，核对内容 |

## 报文和确认

`protocol.py` 用网络字节序 `!2sBB8sIH` 编码 18 字节首部。按顺序是 U3 标志（2）、类型（1）、模式（1）、会话号（8）、块号（4）、载荷长度（2），括号内为字节数。

- 0 号 META 发送文件字节数、总块数和 UTF-8 文件名。DATA 从 1 开始，每块最多 1024 字节。ACK 带回会话号和刚收到的块号，载荷为空。
- L2 每次仅允许一块未确认。超时 2 秒重发同一块，单块最多重传 30 次。接收端对旧块补 ACK，跳过重复写入。最后一块保存完成后才确认，完成记录闲置 120 秒后清理。
- 统计中的 blocks 和 acks 只计数据块，sent_data 含重发。meta_acks 单列，retries 包含元数据重传。seconds 从发送首部开始计时。L1 只计发送过程，L2 计到最后一次确认。
- `channel.py` 按实验讲义的模型实现，两个方向均先判断丢弃，再判断复制和附加时延。另可设置 `--delay`（毫秒）和 `--dup`（概率）。

## L5 双客户端中转

三个终端依次执行。先让 bob 完成注册。alice 发出的数据经 9010 转发，bob 校验完整文件后回复结束确认。此实验不经过 9000。接收目录需支持硬链接，例如 NTFS。已有同名文件时接收端拒绝覆盖。

```text
python l5.py server
python l5.py receive bob --out inbox
python l5.py send alice bob README.md
```

全部程序仅用于本机回环实验。MD5 在此用于对照文件内容。
