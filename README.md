# dlna-miplay

把标准 **DLNA MediaRenderer** 暴露到局域网，收到投送后用 **libav（ffmpeg-next）**
解码/重采样/编码为 AAC-LC 48k 立体声，再通过 [CozyTing](https://github.com/jasirvoriya/cozyting)
的 Rust core 以 **小米妙播（MiPlay）** 协议转发给一个或多个小米音箱。

一个 DLNA 设备可以对应一个音箱，也可以对应一组音箱（多房间同时播放）；
不同 DLNA 设备可以同时投到互不重叠的音箱，但同一个音箱同一时间只允许一个音源。

```
手机 A ──DLNA──> 客厅代理 ──MiPlay──> 音箱 A
手机 B ──DLNA──> 全屋代理 ──MiPlay──> 音箱 A + 音箱 B（多房间）
手机 C ──DLNA──> 书房代理 ──MiPlay──> 音箱 B（与 A/B 不重叠时可同时）
```

## 功能

- DLNA MediaRenderer：AVTransport / RenderingControl / ConnectionManager
- **GENA 事件**：SUBSCRIBE/UNSUBSCRIBE + LastChange NOTIFY（AVT/RCS）
- **Seek**：REL_TIME / ABS_TIME（重启解码器并 seek 到目标位置）
- **设备发现**：`--discover` 列出局域网妙播设备，显示名称、IP、端口、MAC、型号
- **配置文件**：TOML，支持多个 renderer 和音箱组
- **多音箱**：一个 renderer 可同时投到多个音箱；不同 renderer 可并行（不重叠）
- **互斥锁**：同一个音箱被占用时，另一个 renderer 的 Play 返回 UPnP 705
- DLNA 名默认 = 音箱名 + `代理`（可配置）

## 依赖

- Rust（cargo 1.80+）
- FFmpeg 9.x 开发库：`libavcodec` / `libavformat` / `libavutil` / `libswresample`
  - Arch：`sudo pacman -S ffmpeg`
  - Debian/Ubuntu：`sudo apt install libavcodec-dev libavformat-dev libavutil-dev libswresample-dev pkg-config`

## 构建

```bash
cargo build --release
```

## 发现音箱

```bash
./target/release/dlna-miplay --discover
```

输出示例：

```
NAME        IP             PORT   MAC                 MODEL      MIPLAY
客厅音箱    192.168.1.10   56666  AA:BB:CC:DD:EE:01   示例型号   yes
书房音箱    192.168.1.11   56666  AA:BB:CC:DD:EE:02   示例型号   yes
```

- `PORT` 是 MiConnect mDNS 的 SRV 端口（妙播控制通道固定 TCP 8899）；
- `MAC` 由 TXT 里的 base64 解码；
- `--json` 输出机器可读格式；`--secs 6` 调整扫描时间。

## 配置

`dlna-miplay.toml`：

```toml
[server]
bind = "0.0.0.0"
base_port = 49152
name_suffix = "代理"

[[renderers]]
name = "客厅"
speakers = ["192.168.1.10"]

[[renderers]]
name = "全屋"
speakers = ["192.168.1.10", "192.168.1.11"]

[[renderers]]
name = "书房"
speakers = ["192.168.1.11"]
```

- 每个 `[[renderers]]` 生成一个 DLNA 设备，HTTP 端口为 `base_port + 序号`；
- DLNA 名默认是 `name + name_suffix`，例如 `客厅代理`；
- `dlna_name = "..."` 可直接覆盖；
- `name` 省略时按第一个音箱 IP 通过 mDNS 解析。

不想手写时可以用 `genconf` 从发现结果生成：

```bash
# 发现后直接生成 dlna-miplay.toml
./target/release/dlna-miplay genconf

# 指定输出 / 覆盖已有文件 / 打印到 stdout
./target/release/dlna-miplay genconf --output /tmp/gen.toml --force
./target/release/dlna-miplay genconf --output -
```

生成规则：

- 每个发现的音箱生成一个 `[[renderers]]`（单音箱），写入 `name` / `speakers` / `mac` / `port`；
- 末尾追加一个 `name = "全部音箱"` 的 renderer，`speakers` 包含所有发现的音箱；
- `name_suffix` 仍由 `[server]` 控制。

## 运行

```bash
./target/release/dlna-miplay --config dlna-miplay.toml
```

启动日志：

```
DLNA '客厅代理' on http://192.168.1.100:49152/description.xml -> MiPlay 192.168.1.10 (mac=AA:BB:CC:DD:EE:01, port=56666)
DLNA '全屋代理' on http://192.168.1.100:49153/description.xml -> MiPlay 192.168.1.10, 192.168.1.11
```

## 多设备 / 互斥规则

- **一个 renderer 多个音箱**：`speakers = [a, b]`，一次 `CastSession` 同时投到 a、b；
- **不同 renderer 并行**：只要音箱集合不重叠，各自 Play 都成功；
- **重叠冲突**：若某个音箱已被另一个 renderer 占用，Play 返回
  `UPnP 705 Transport is locked`，日志：
  ```
  Play rejected: speaker 192.168.1.10 is already playing another source
  ```
- 锁在 `Stop`、播放失败/播完、进程退出时释放；同一个 renderer 换 URI/Seek 不会释放自己的锁。

## 已知限制

- 只实现 DLNA MediaRenderer 常用动作；`Next`/`Previous` 不支持；
- GENA 只发 `LastChange`（AVT/RCS），ConnectionManager 事件为空；
- `Seek` 通过重启输入流实现，直播流可能不支持；
- 只支持 DLNA，不支持 Miracast；
- 音量映射到妙播接收端，`Mute` 用音量 0 模拟。

## systemd（可选）

单元文件见 [dlna-miplay.service](dlna-miplay.service)，把其中的
`/path/to/dlna-miplay` 替换成本仓库所在目录后安装：

```bash
sed "s#/path/to/dlna-miplay#${PWD}#g" dlna-miplay.service | sudo tee /etc/systemd/system/dlna-miplay.service > /dev/null
sudo systemctl daemon-reload
sudo systemctl enable --now dlna-miplay
```

## 说明

- 本项目只做“局域网内把音频投给自己家的音箱”，不绕过任何设备鉴权；
- 妙播部分复用 CozyTing 的开源 Rust core（AGPL-3.0），本程序按其许可证使用。
