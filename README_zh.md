# Gullix-core

<p align="center">
  <b>基于 QUIC 的点对点 NAT 穿透内核（Go 编写）。</b><br/>
  用公钥标识节点，让位于 NAT / 防火墙后的机器彼此直连；直连不通时自动回退中继。
</p>

<p align="center">
  <a href="https://github.com/X140J/Gullix-core/actions/workflows/go.yml"><img src="https://github.com/X140J/Gullix-core/actions/workflows/go.yml/badge.svg" alt="Build Status"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg" alt="License: AGPL-3.0"></a>
  <a href="https://go.dev/dl/"><img src="https://img.shields.io/badge/go-1.27%2B-00ADD8.svg" alt="Go 1.27+"></a>
  <a href="#支持的平台"><img src="https://img.shields.io/badge/platform-linux%20%7C%20windows-lightgrey.svg" alt="Platforms"></a>
</p>

[English](README.md) | [中文文档](README_zh.md)

---
## 相关项目

- [Gullord/Gullix](https://github.com/Gullord/Gullix) — 基于本核心构建的 Gullix 桌面端应用与生态。

  
## Gullix-core 是什么？

Gullix-core 是 Gullix 桌面生态中的网络内核。它用 **Ed25519 公钥**而不是 IP
地址来标识节点，在节点之间建立端到端加密隧道，因此处于运营商 CGNAT、家用路由
器或企业防火墙后的设备依然可以被访问，也依然可以主动访问别人。

与传统反向代理不同，它没有集中式数据面。一台公网可达的**灯塔（lighthouse）**
节点只负责帮助节点互相发现；随后流量通过 QUIC（UDP）**直连**，直连失败时才经由
按实时 RTT 选出的**单跳中继**转发。任何对端在数据被接受之前，都必须先通过
挑战-应答签名证明其持有对应私钥；运维者还可以用白名单或交互式授权审批流，
决定是否放行陌生节点。

内核同时提供：

- **仅本机可用的 gRPC 控制接口**（TLS + 每个节点独立的 `PassKey`），供 TUI
  与桌面端调用；
- 节点间的 **TCP/UDP 端口转发**；
- 将多个节点组成虚拟三层网络的 **TUN 模式**；
- **NAT 行为诊断**（STUN / RFC 5780 的映射与过滤行为测试）；
- 延迟、单节点收发流量统计、连接拓扑图与连接历史。

## 目录

- [架构](#架构)
- [功能特性](#功能特性)
- [快速开始](#快速开始)
  - [编译](#编译)
  - [初始化节点](#初始化节点)
  - [运行](#运行)
- [使用示例](#使用示例)
  - [连接两个节点](#连接两个节点)
  - [向对端暴露 TCP 服务](#向对端暴露-tcp-服务)
  - [TUN 模式](#tun-模式)
  - [中继回退](#中继回退)
  - [网络环境诊断](#网络环境诊断)
- [配置说明](#配置说明)
- [gRPC 接口](#grpc-接口)
- [Linux 部署](#linux-部署)
- [支持的平台](#支持的平台)
- [开发与发布](#开发与发布)
- [安全须知](#安全须知)
- [文档](#文档)
- [许可证](#许可证)

## 架构

```text
              ┌───────────────────────────────────────┐
              │  TUI / 桌面端（仅本机）                │
              │  gRPC over TLS · 请求头 x-gullix-key  │
              └───────────────────┬───────────────────┘
                                  │ 127.0.0.1:9000
              ┌───────────────────▼───────────────────┐
              │              Gullix-core              │
              │  jetty_nat  NAT / QUIC / 身份认证      │
              │  engine     gRPC 控制面               │
              │  tui        终端客户端                │
              └──────┬───────────────────┬────────────┘
                     │ QUIC (UDP)        │ TUN (三层)
        ┌────────────▼───────┐   ┌───────▼────────────┐
        │ 节点 A（NAT 后）   │   │ 节点 B（NAT 后）   │
        └────────┬───────────┘   └───────┬────────────┘
                 │      直连打洞          │
                 └──────────┬────────────┘
                            │ 直连失败时
                 ┌──────────▼───────────┐
                 │ 灯塔 / 中继节点      │
                 │ 节点发现 + 单跳中继  │
                 └──────────────────────┘
```

关键设计：

| 模块 | 职责 |
| --- | --- |
| `jetty_nat` | QUIC 传输、打洞、控制流/数据流、身份校验、白名单与授权、端口转发、TUN、中继、延迟与流量统计 |
| `engine` | 本机 gRPC `CoreEngine` 服务、外部授权桥接、TLS + `PassKey` 鉴权 |
| `tui` | 终端客户端，只连接已在运行的核心，不自行监听网络 |
| `core_grpc` / `jetty_grpc` | 本机控制接口与节点间协议的 protobuf 生成代码 |
| `auth` | Ed25519 密钥对与 IPC `PassKey` 生成 |
| `tun` / `stun` | Linux / Windows 的 TUN 设备抽象与 STUN 辅助实现 |

一条节点连接在单个 QUIC 连接上承载一条控制流和按需创建的数据流。控制流负责身份
挑战、状态心跳、转发与中继信令；如果不涉及中继，业务流量不会离开这条 QUIC 连接。

## 功能特性

| 能力 | 说明 |
| --- | --- |
| **身份与信任** | 每个节点独立生成 Ed25519 密钥对；所有入站连接都做挑战-应答签名校验；本机 `PassKey` 使用恒定时间比较；独立白名单文件；可选交互式授权（`BindConnectEvent`），超时时间可配置；超时、无订阅者或被拒绝时默认拒绝 |
| **传输层** | 基于 UDP 的 QUIC（TLS 1.3），每节点一个 UDP 端口，控制流与数据流多路复用，心跳驱动在线/离线状态 |
| **节点发现** | 灯塔自动连接地址 + `config/autoconn` 目标（公钥或 `host:port`）；统一的 `Connect` 入口自动解析地址、公钥与中继 |
| **中继** | 指定节点中继；或自动在在线直连邻居中并发探测，选择两段 RTT 之和最小的单跳中继，失败自动回退下一个候选 |
| **端口转发** | 通过 JSON 规则文件对外声明 TCP/UDP 服务；接口支持启动、查询、停止、删除转发会话，两端状态一致 |
| **TUN 模式** | 用可配置的 IP 池与网关把节点组成虚拟三层网络；支持自动转发与复制宿主网络配置；Linux `/dev/net/tun`、Windows wintun |
| **可观测性** | 单节点延迟、收发字节数、丢包率、连接拓扑图、`tmp/` 下的连接历史、`GetViewInfo` 中的结构化网络诊断 |
| **NAT 诊断** | STUN Binding 与 RFC 5780 映射/过滤行为探测，后台每 10 分钟刷新；纯 Go 实现，不需要 coturn 或 CGO |
| **运维友好** | 配置严格校验并返回带错误码的 `ConfigError`，非法输入拒绝启动，前台进程便于 systemd 托管，无 CGO 交叉编译 |

## 快速开始

### 编译

需要 **Go 1.27 或更高版本**。

```bash
git clone https://github.com/X140J/Gullix-core.git
cd Gullix-core

# 核心引擎
go build -trimpath -ldflags "-s -w" -o gullix-core .

# 初始化程序（生成全新身份，绝不覆盖已有身份）
go build -trimpath -ldflags "-s -w" -o gullix-init ./cmd/gullix-init

# 可选：终端 UI（连接已运行的核心）
go build -trimpath -ldflags "-s -w" -o gullix-tui ./cmd
```

### 初始化节点

初始化程序会写入 `config/core.ini` 与 `config/whitelist`，生成 Ed25519 身份和
本机 IPC `PassKey`。只要已存在身份就拒绝执行，可安全重试。

```bash
chmod 700 config                 # Linux：配置目录权限必须为 0700
./gullix-init --name node-a --port 5502
```

生成的身份就是本节点的唯一凭证：

- **务必备份。** 丢失 `config/core.ini` 就等于丢失节点身份，以及所有基于该公钥
  建立的授权。
- **禁止提交。** `config/core.ini` 已被 `.gitignore` 忽略，不要手动加入版本库。
- **收紧权限。** `config/` 为 `0700`，`core.ini` 与 `whitelist` 为 `0600`。
- **白名单默认关闭。** `gullix-init` 生成的配置是 `WhiteListMode = false`、
  `AuthApproveTimeout = 0`（表示使用默认 30 秒）。对公网开放前，请先把对端公钥
  写入 `config/whitelist`，再把 `WhiteListMode` 改为 `true`。

> **不要用模板启动。** 加载器发现 `PublicKey`、`PrivateKey` 或 `PassKey` 为空时，
> 会认为配置不完整，**自动生成并写回一套新凭证**。用 `config/core.ini.example`
> 或残缺的备份启动，会静默地把节点变成一个全新身份。

### 运行

```bash
./gullix-core      # 核心引擎，前台运行，Ctrl-C 停止
./gullix-tui       # 可选终端 UI，通过 gRPC 连接本机核心
```

核心以工作目录为基准读取 `./config/core.ini`，日志写入 `logs/core.log`，监听：

- `UDP <listenPort>`（默认 `5502`）用于节点间通信；
- `127.0.0.1:9000` 用于本机 gRPC 接口。

TUI 与桌面端必须使用相同的工作目录（或至少使用相同的 `config/core.ini` 与
`CoreGRPCAddr`）。

## 使用示例

### 连接两个节点

节点 A、B 各自运行一个核心。开启 `WhiteListMode = true` 后，B 只接受 **B 的**
`config/whitelist` 中列出的公钥——先把 A 的公钥写进去：

```text
# 节点 B 的 config/whitelist
# 格式：<64 位十六进制 Ed25519 公钥> = <备注>
3f1c9a...e7 = node-a
```

然后在 A 上按公钥连接（也支持 `host:port`、`[IPv6]:port` 和域名）：

```text
# 在节点 A 的 TUI 中
connect 3f1c9a...e7
```

`WhiteListMode = true` 且白名单为空时，任何人都无法接入。陌生节点接入时，如果
有应用订阅了 `BindConnectEvent`，内核会把请求推送给运维者审批（默认等待 30 秒，
可用 `AuthApproveTimeout` 调整）；审批结果可选择把该公钥写入白名单。无人订阅、
超时或被拒绝，连接都会被拒绝。

### 升级节点连接

请同时升级连接两端和所用的中继节点。新版身份签名绑定当前 QUIC 会话，仍采用旧版
挑战签名的节点需要一并升级。

### 向对端暴露 TCP 服务

节点 B 在本机 `127.0.0.1:25565` 运行服务，并在 `config/forward` 中声明：

```json
{
  "node-b|127.0.0.1:25565|tcp": {
    "name": "node-b|127.0.0.1:25565|tcp",
    "notice": "Minecraft 服务器",
    "lAddr": "127.0.0.1:25565",
    "proto": "tcp"
  }
}
```

在 `config/core.ini` 中启用转发：

```ini
[ForwardConfig]
On          = true
ForwardPath = ./config/forward
```

两端都要开启转发，并把对端公钥加入本机 `config/whitelist`。如果希望通过 A 上的
`127.0.0.1:25565` 访问 B 的服务，在 B 给 A 的公钥授予 `127.0.0.1:25565/tcp`
的 `forward_dial`，在 A 给 B 的公钥授予同一地址的 `forward_listen`。配置格式见
[对端权限](#对端权限)。

在 B 上调用 `StartForwardByName`，将 `InfoName` 设为 A 的节点名。`Forward.LAddr`
填写 B 上的服务地址，`Forward.RAddr` 填写 A 上的监听地址。发起转发的一端负责拨号，
对端负责监听。TCP 与 UDP 使用相同的权限规则。可用 `GetInfoForwards` 查询会话，
用 `StopOnForwardServer` 或 `DeleteForward` 结束会话。

### TUN 模式

把节点组成虚拟网络需要更高权限：

- **Linux**：`iproute2`、`/dev/net/tun`、`CAP_NET_ADMIN`（或 root）。
- **Windows**：`wintun.dll` 与 `gullix-core.exe` 放在同一目录，并以管理员身份运行。

```ini
[TunConfig]
On          = true
AutoForward = false
IPPool      = 192.168.90.0/24
Gateway     = 192.168.90.1
CopyNetWork = false
```

两端都要为对方的白名单公钥设置 `tun_join`。连接对端后，调用 `StartTunMode` 并传入
节点名。接收端从 `10.240.0.0/16` 分配一个 `/24` 网段。本机 hosts 别名使用对端公钥，
格式为 `gx-<公钥前 32 个十六进制字符>.gullix`。

### 中继回退

对称 NAT 和部分 CGNAT 环境下打洞会失败，此时使用单跳中继：

- `RelayConnect`：指定中继节点；
- `AutoRelayConnect`：并发探测在线的直连邻居（限制并发数），选择两段 RTT 之和
  最小的节点，中继拒绝时依次回退下一个候选。

默认灯塔 `scpu.top:5504` 只是方便使用的汇聚节点，不是可信第三方：业务流量依旧由
QUIC 端到端加密，你也可以把 `LighthouseConfig.Addr` 指向自建节点。

### 网络环境诊断

```ini
[NetworkConfig]
Disabled = false
Server   = stunserver2025.stunprotocol.org:3478
```

核心启动时会在后台探测 IPv4 UDP STUN 服务器，并每 10 分钟刷新一次结果。观测结果
以文本摘要（`GetViewInfo.Network`）和结构化 `NetworkDiagnostic`（映射行为、
过滤行为、公网映射地址、探测时间）两种形式提供。诊断使用独立 socket，与 QUIC
端口无关，因此它报告的映射地址**不能**作为本节点的 QUIC 地址对外发布。

状态机、测量边界与测试命令见 [docs/network-diagnostics.md](docs/network-diagnostics.md)。

## 配置说明

核心读取 `./config/core.ini` 并严格校验，但请注意：身份字段缺失时会被重新生成
（见[初始化节点](#初始化节点)中的警告）。

```ini
FirstTime = true

[KeyConfig]
PublicKey  =            ; Ed25519 公钥（十六进制），由 gullix-init 生成
PrivateKey =            ; Ed25519 私钥（十六进制），由 gullix-init 生成
PassKey    =            ; 本机 IPC 通信密钥，为空时 gRPC 服务拒绝启动

[CommonConfig]
CoreGRPCAddr       = 127.0.0.1:9000
listenPort         = 5502
name               = node-a
; gullix-init 默认写 false；填好 config/whitelist 后再改为 true
WhiteListMode      = true
AuthApproveTimeout = 30

[LighthouseConfig]
AutoConnect = true
Addr        = scpu.top:5504

[ForwardConfig]
On          = false
ForwardPath = ./config/forward

[NetworkConfig]
Disabled = false
Server   = stunserver2025.stunprotocol.org:3478

[TunConfig]
On          = false
AutoForward = false
IPPool      = 192.168.90.0/24
Gateway     = 192.168.90.1
CopyNetWork = false
```

| 节 | 键 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `KeyConfig` | `PublicKey` / `PrivateKey` | — | 节点身份，64 位十六进制 Ed25519，必须完整且相互匹配 |
| `KeyConfig` | `PassKey` | — | 本机控制凭证，gRPC 接口必需 |
| `CommonConfig` | `CoreGRPCAddr` | `127.0.0.1:9000` | gRPC 监听地址，必须是回环地址 |
| `CommonConfig` | `listenPort` | `5502` | 节点间 QUIC UDP 端口 |
| `CommonConfig` | `name` | `null` | 节点名，对端与界面中显示，需唯一 |
| `CommonConfig` | `WhiteListMode` | `false` | 要求白名单记录或交互审批 |
| `CommonConfig` | `AuthApproveTimeout` | `30` | 外部授权等待秒数，`<= 0` 使用默认值 |
| `CommonConfig` | `DaemonAddr` | `127.0.0.1:6700` | 保留/兼容字段，当前核心只监听 `CoreGRPCAddr` |
| `LighthouseConfig` | `AutoConnect` | `true` | 启动时连接灯塔 |
| `LighthouseConfig` | `Addr` | `scpu.top:5504` | 灯塔 `host:port` |
| `ForwardConfig` | `On` | `false` | 启用转发规则 |
| `ForwardConfig` | `ForwardPath` | `./config/forward` | JSON 规则文件，启用转发时必须存在 |
| `NetworkConfig` | `Disabled` | `false` | 关闭公共 STUN 探测 |
| `NetworkConfig` | `Server` | `stunserver2025.stunprotocol.org:3478` | STUN / RFC 5780 服务器 |
| `TunConfig` | `On` | `false` | 启用 TUN 模式 |
| `TunConfig` | `AutoForward` | `false` | 为对端流量自动安装路由 |
| `TunConfig` | `IPPool` / `Gateway` | `192.168.90.0/24` / `192.168.90.1` | 虚拟网段与网关 |
| `TunConfig` | `CopyNetWork` | `false` | 把宿主网络配置复制到虚拟网卡 |
| `FirstTime` | — | `true` | 兼容字段，本身不会生成凭证 |

配套文件（均已被 git 忽略）：

| 文件 | 格式 |
| --- | --- |
| `config/whitelist` | 每行 `<公钥> = <备注>`，`#` 开头为注释 |
| `config/peer-permissions.json` | 按公钥配置的转发和 TUN 权限 |
| `config/autoconn` | 每行 `<公钥|host:port> = <备注>`，启动时尝试连接 |
| `config/forward` | JSON 对象，转发服务项包含 `name`、`notice`、`lAddr`、`proto` |

启动失败会返回带错误码的 `ConfigError`：`CONFIG_MISSING`、`CONFIG_READ`、
`CONFIG_PARSE`、`CONFIG_INVALID`。错误文本不会包含私钥。

### 对端权限

核心启动时读取 `config/peer-permissions.json`，修改后需重启。把示例键替换为
`config/whitelist` 中对端的小写十六进制公钥。缺少文件或相应授权项时，该权限默认关闭，
`WhiteListMode = false` 时也适用。

```json
{
  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef": {
    "tun_join": true,
    "forward_dial": [
      { "network": "127.0.0.1/32", "protocol": "tcp", "port_start": 25565, "port_end": 25565 }
    ],
    "forward_listen": [
      { "network": "127.0.0.1/32", "protocol": "tcp", "port_start": 25565, "port_end": 25565 }
    ]
  }
}
```

地址支持数字 IP 或 CIDR。协议可填 `tcp`、`udp` 或 `any`，端口范围为 1 至 65535，
包含两个边界。

## gRPC 接口

控制面是仅本机可用的 `CoreEngine` 服务，使用 TLS 与内存中生成的自签名证书
（仅对 `127.0.0.1` / `localhost` 有效）；每次调用都必须在 metadata 中携带节点的
`PassKey`，键名为 `x-gullix-key`。客户端需要接受这张临时证书——TUI 使用
`InsecureSkipVerify`，实际身份校验依赖 `PassKey`。

| 分组 | 接口 |
| --- | --- |
| 状态 | `GetViewInfo`、`GetVersion`、`GetAllConnections`、`GetConnectionMap`、`GetCoreConfig`、`GetInfoByName`、`GetInfoByPubKey`、`GetInfoConnections`、`GetInfoForwards`、`GetInfoOnForwards`、`GetInfoNetStatus` |
| 连接 | `Connect`、`DirectConnect`、`JettyConnect`、`ToPubKeyConnect`、`RelayConnect`、`AutoRelayConnect`、`ReAutoConnect`、`ReconnectInfoByName`、`DisconnectInfoByName`、`RemoveInfoByName` |
| 转发 | `SetNewForward`、`StartForwardByName`、`StopOnForwardServer`、`DeleteForward`、`GetOnForwardServers` |
| 安全 | `AddWhitelistPubKey`、`BindConnectEvent`（双向授权流） |
| TUN 与生命周期 | `StartTunMode`、`CloseCore`、`RestartEngine` |
| 订阅流 | `SubscribeConnect`、`SubscribeForward`、`SubscribeCurrentSpeed`、`SubscribeCoreMsg` |

`grpcurl` 示例：

```bash
grpcurl -insecure \
  -H 'x-gullix-key: <PassKey>' \
  -d '{"Target":"3f1c9a...e7"}' \
  127.0.0.1:9000 JettyNat.CoreEngine/Connect
```

## Linux 部署

```bash
# 在目标主机编译（或使用匹配的 GOARCH 交叉编译）
go build -trimpath -ldflags "-s -w" -o gullix-core .
go build -trimpath -ldflags "-s -w" -o gullix-init ./cmd/gullix-init

# 部署 gullix-core、gullix-init、scripts/gullix-linux.sh 与 config/ 目录
bash scripts/gullix-linux.sh --init-only --name node-a --port 5502
bash scripts/gullix-linux.sh          # 前台运行，最终 exec 核心
```

启动脚本会切换到安装目录、创建 `logs/` 与 `tmp/`、检查文件权限（配置目录 `0700`，
敏感文件 `0600`），最后 `exec` 核心进程，因此 systemd 的信号能直接送达 Go 进程。

```ini
# /etc/systemd/system/gullix-core.service
[Unit]
Description=Gullix-core NAT traversal engine
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=gullix
Group=gullix
WorkingDirectory=/opt/gullix
ExecStart=/usr/bin/bash /opt/gullix/scripts/gullix-linux.sh
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

运维清单：

- 防火墙只放行 `UDP <listenPort>`，绝不要暴露 `127.0.0.1:9000`。
- 启用 TUN 时增加 `AmbientCapabilities=CAP_NET_ADMIN`（或使用 root），并确认
  `/dev/net/tun` 存在。
- 不要使用本仓库中的开发配置 `config/core.ini`，它包含真实身份。
- 安全备份 `config/core.ini`；换机前先恢复它——生成新身份会使已有授权全部失效。

初始化约定与错误码详见 [docs/initialization.md](docs/initialization.md)。

## 支持的平台

| 目标 | 状态 |
| --- | --- |
| Linux amd64 | 发布目标 |
| Linux armv7（`GOARM=7`） | 发布目标 |
| Windows amd64 | 发布目标 |
| 其他 Go 目标 | 尽力支持；TUN 需要对应平台实现 |

Windows 的 TUN 模式需要在可执行文件旁放置 `wintun.dll` 并以管理员身份运行；
Linux 的 TUN 需要 `/dev/net/tun` 与 `CAP_NET_ADMIN`。

## 开发与发布

```bash
go build ./...
go vet ./jetty_nat/... ./engine/... ./tui/... ./load/...
go test -race ./jetty_nat/... ./engine/... ./tui/...
```

CI 在每次向 `main` 推送或提交 PR 时执行构建与测试
（`.github/workflows/go.yml`）。

每次向 `main` 推送都会得到一个独立版本号（`v<Base>-dev.<运行号>+g<提交号>`）
并自动发布预发行版；推送 `v1.2.3` 这类标签发布正式版，推送 `v0.26.12aw` 这类
标签发布快照版（同样标记为预发行）。版本号由 `scripts/version.sh` 统一推导，
再通过 `-ldflags` 注入二进制，因此 `gullix-core --version`、启动日志与 TUI
状态栏显示的都是同一个值。完整规则、快照发布与产物命名见
[docs/versioning.md](docs/versioning.md)。

本地打包流水线（`scripts/build.bat`、`version.bat`、`publish.bat`）仍在
`scripts/` 中，但它们不在版本库内，正式发布请使用 CI。

## 安全须知

- **身份即凭证。** `config/core.ini` 同时保存 Ed25519 私钥和本机 `PassKey`，请像
  对待 SSH 主机密钥一样对待它：权限 `0600`、安全备份、永不提交、不随发布包分发。
- **控制面只留在本机。** `CoreGRPCAddr` 必须是回环地址；把 gRPC 端口暴露到网络，
  等于把 `PassKey` 鉴权面暴露出去（虽然有 TLS，但并非为远程调用设计）。
- **白名单开启后默认拒绝。** `WhiteListMode = true` 且白名单为空时拒绝所有人；
  陌生节点只能通过显式授权决策接入。初始化器默认写入 `false`，请按需显式开启。
- **先验签，再鉴权。** 挑战-应答签名总是在白名单与授权逻辑之前执行，因此对端无法
  冒充已授权公钥。
- **备份要完整。** 加载器会重新生成缺失的身份字段；用残缺备份启动会静默生成新身份，
  而不是报错。
- **诊断结果只是观测。** STUN 映射地址来自独立诊断 socket，不能作为 QUIC 地址发布。
  多层 NAT、VPN、容器与代理仍可能导致打洞失败，这正是中继回退存在的意义。

安全问题请通过本仓库的 GitHub 私密安全公告（Security Advisory）报告，不要公开提 issue。

## 文档

| 文档 | 内容 |
| --- | --- |
| [docs/initialization.md](docs/initialization.md) | 初始化/恢复设计、配置错误契约、当前兼容边界 |
| [docs/network-diagnostics.md](docs/network-diagnostics.md) | STUN/RFC 5780 实现、状态机、测量边界、验证命令 |
| [docs/versioning.md](docs/versioning.md) | 版本号规则、GitHub 发布流程、产物命名 |
| [config/core.ini.example](config/core.ini.example) | 带注释的配置模板 |

## 许可证

Gullix-core 采用 **GNU Affero 通用公共许可证第 3 版或更高版本**
（AGPL-3.0-or-later）授权，完整条款见 [LICENSE](LICENSE)。

```text
Copyright (C) 2026  X140J

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.
```

由于采用 AGPL，把修改后的版本作为网络服务对外提供即构成分发：你必须向该服务的用户
提供对应的源码（AGPL 第 13 条）。源码文件均带有许可声明；由 `protoc` 依据
AGPL 授权的 `.proto` 文件生成的 `*.pb.go` 同样适用本许可证。第三方依赖保留其各自
许可证，详见 `go.sum` 与各模块仓库。
