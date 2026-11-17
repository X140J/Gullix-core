# Go 网络环境诊断

内核直接使用 Go `net` 和 `github.com/pion/stun/v3` 完成 STUN Binding / RFC 5780 行为发现。不调用 `turnutils`，不需要安装 coturn，不依赖 shell、CGO 或管理员权限。当前诊断明确测试 **IPv4 UDP**；Windows/Linux 使用同一实现。IPv6 可用性和 TCP NAT 不在本次检测范围内。

## Go 方法

包路径为 `core/jetty_nat`，包名为 `JettyNat`。

- `ProbeSTUN(ctx context.Context, server string) (NetworkDiagnostic, error)`：只获取公网映射，最长 5 秒（包含 DNS）。
- `DetectNetwork(ctx context.Context, server string) (NetworkDiagnostic, error)`：RFC 5780 映射和过滤测试，最长 20 秒（包含 DNS）；调用方可以传更短的 context。
- `manager.GetNetworkDiagnostic() NetworkDiagnostic`：读取后台缓存的并发安全快照，不发网络请求。
- `manager.RefreshNetworkDiagnostic(ctx context.Context, server string) (NetworkDiagnostic, error)`：主动检测并更新缓存。空 server 使用默认服务。

`server` 格式为 `host:port`，例如 `stunserver2025.stunprotocol.org:3478`。公共服务没有可用性保证，可以换成自建 RFC 5780 服务。

返回值包含 State、Reachable、MappedAddr、Mapping、Filtering、Server、CheckedAt、Detail。即使返回 error，也应检查部分结果：服务器不支持 RFC 5780 时，Reachable 与 MappedAddr 仍可能有效。

| State | 意义 |
| --- | --- |
| checking | 首次后台测试尚未完成 |
| complete | 映射、过滤流程均已完成 |
| partial | 基础 STUN 成功，后续测试未完成 |
| unsupported | 缺少可用的 RFC 5780 备用地址 |
| unavailable | 尚未取得有效基础响应；不能据此断言 UDP 被封锁 |
| binding_only | 只执行了 ProbeSTUN |
| disabled | 已关闭后台诊断 |

Mapping / Filtering 分别可能为 `endpoint_independent`、`address_dependent`、`address_and_port_dependent`、`unknown`。保留映射与过滤两个维度，不强行将复杂环境归类为 NAT1/NAT2/NAT3/NAT4。EIM+APDF 通常对应传统的端口受限锥形 NAT。

## 内核配置与展示

`config/core.ini` 可增加：

```ini
[NetworkConfig]
Disabled = false
Server = stunserver2025.stunprotocol.org:3478
```

没有该节时默认启用并使用默认服务。`Disabled=true` 关闭公共 STUN 请求。修改后重启内核生效；本次没有修改现存节点的配置/身份。

内核启动时异步检测，每 10 分钟重新检测；失败不影响 QUIC 或本地 gRPC 启动。切网后可由 Go 调用方主动刷新；目前没有新增 TUI 手动刷新命令。

`GetViewInfoResponse` 在保留原字段编号的基础上新增：

- `Network`（字段 3）：状态面板可读摘要。
- `NetworkDiagnostic`（字段 4）：结构化结果，含 RFC3339 UTC 检测时间与 `Scope=ipv4_diagnostic_socket`。

TUI 通过原有周期状态查询更新右侧 Network 信息。现有第三方客户端可以继续忽略新字段；要读取结构化结果，需要用更新后的 proto 重新生成客户端。对等节点的 `jetty_grpc` 协议不变。

## 测量边界

诊断使用独立 UDP socket，不读取 QUIC 占用的 socket。映射测试的不同目标复用同一诊断 socket；过滤测试使用另一个新 socket，避免映射探测提前打开过滤规则。

**MappedAddr 是诊断 socket 的公网端点，不能用于发布 QUIC 地址或直接拿去打洞。** QUIC 打洞候选的获取需要另行设计同 socket 的报文分流。本功能只向用户说明网络路径的观测行为。

每个 STUN 事务最多尝试三次，校验事务 ID、响应类型和实际来源；过滤前检查备用端点可达，过滤超时后复核基础通路。即便如此，丢包或服务端改源功能异常仍可能影响分类，结果不保证实际 P2P 成功。多级 NAT、VPN、容器、代理路由影响的是运行该内核进程的实际出站路径。

## 验证

本地协议测试使用四个真实回环 UDP 端点，覆盖九种映射/过滤组合、无 RFC 5780、改源请求拒绝和 context 取消；测试中的公网映射地址是明确的协议夹具。

```bash
go test ./jetty_nat -run 'Test(DetectNetwork|ProbeSTUN|NetworkDiagnostic)' -count=1
go test ./engine ./tui
go test -race ./jetty_nat ./engine ./tui -run 'Test(DetectNetwork|ProbeSTUN|NetworkDiagnostic|GetViewInfoTransportsNetworkObservation|MashStatusPanel|StatusUpdates)' -count=1
```

公共服务实测为显式开启，默认单元测试不依赖外网：

```bash
# Linux / Git Bash
GULLIX_STUN_TEST_SERVER=stunserver2025.stunprotocol.org:3478 go test ./jetty_nat -run '^TestNetworkDiagnosticPublicServer$' -v -count=1
```

```powershell
# Windows PowerShell
$env:GULLIX_STUN_TEST_SERVER = 'stunserver2025.stunprotocol.org:3478'
go test ./jetty_nat -run '^TestNetworkDiagnosticPublicServer$' -v -count=1
Remove-Item Env:GULLIX_STUN_TEST_SERVER
```
