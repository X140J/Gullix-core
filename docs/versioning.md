# 版本号设计

> 结论：**版本号只有一个事实来源 —— git 标签。** 源码里不保存版本字符串，
> 也不使用 `time.Now()` 之类的运行期时间；CI 把算好的版本号通过 `-ldflags`
> 注入二进制，本地构建则由 Go 工具链自动写入的 VCS 信息补齐。
> 这样「同一份代码 = 同一个版本号」，任意二进制都能反查到确切的提交。


## 版本号格式

统一 `v` 前缀 + [SemVer 2.0](https://semver.org/lang/zh-CN/)：

| 场景 | 版本号示例 | 说明 |
| --- | --- | --- |
| 正式发布（打标签） | `v1.2.0` | 标签名就是版本号，二进制内的版本号完全一致 |
| 候选版本（打标签） | `v1.2.0-rc.1` | 带 `-` 的标签在 GitHub 上标记为预发行 |
| main 每次推送 | `v0.1.0-dev.128+g18e6c29` | `128` 是 Actions 运行号；标签为 `v0.1.0-dev.128-g18e6c29` |
| 快照发布（打标签） | `v0.26.12aw` | 非 SemVer 的快照标签，Release 标记为预发行 |
| 快照线开发版 | `v0.26.12aw.128+g18e6c29` | `Base` 带后缀时，运行号再追加一段 |
| 本地构建（有改动） | `v0.1.0-dev.89-dirty+g18e6c29` | `-dirty` 表示工作区有未提交内容 |

规则细节：

- **主版本之前用 `0.x`**：`0.1.0` 写在 `version/version.go` 的 `const Base`。
  只有要跨越开发线（例如正式进入 1.0）时才需要改它，日常完全不用碰。
- **开发版不占用正式版本号**：`v0.1.0-dev.*` 永远小于 `v0.1.0`，因此
  `v1.2.0-dev.xx` 不会与已发布的 `v1.2.0` 混淆。
- **标签里带提交号、版本号里用 `+` 元数据**：git 标签是
  `v0.1.0-dev.128-g18e6c29`，二进制版本号是 `v0.1.0-dev.128+g18e6c29`。
  这样即使运行号被重置，标签也不会与历史版本撞车；而 SemVer 规定构建元数据
  不参与比较，工具排序仍按 `dev.128` 走。
- **运行号单调递增**：使用 `github.run_number`（同一工作流的运行序号，只增不减），
  所以每次推送一定得到一个新版本号；重跑同一次构建则复用同一个号，便于对账。

## 版本号从哪来

```
git 标签 / 运行号  ──►  scripts/version.sh  ──►  -ldflags -X core/version.version=...
                                                        │
                                          version 包 + debug.ReadBuildInfo
                                                        │
                                  --version / 启动日志 / TUI 状态栏
```

优先级（`scripts/version.sh`）：

1. 环境变量 `GULLIX_VERSION`（手工构建时强制指定）
2. 推送 `v*` 标签 → 标签名即版本号
3. 其余情况 → `v<Base>-dev.<运行号>+g<提交号>`；本地没有运行号时退化为
   "自上一个正式标签以来的提交数"

未注入时（`go build ./...`、`go test ./...`），`version` 包从
`debug.ReadBuildInfo()` 读取 `vcs.revision` / `vcs.time` / `vcs.modified`，
因此本地随手编译也会带上提交号与 `-dirty`，无需任何参数。

## 推送快照版本（`0.26.12aw` 这种）

快照版本用**标签**发，不要改 `Base` 的语义：标签名原样成为版本号，
Release 自动标记为预发行（不会抢占 "Latest"），资产名形如
`gullix-core-v0.26.12aw-linux-armv7.tar.gz`。

```bash
# 两种写法都行，v 前缀会被补到版本号上，但 Release 落在你实际推送的那个标签上
git tag -a v0.26.12aw -m "snapshot 0.26.12aw"
git push origin v0.26.12aw

git tag -a 0.26.12aw -m "snapshot 0.26.12aw"   # 不带 v 也可以
git push origin 0.26.12aw
```

工作流会输出 `snapshot=true`，Release 说明里的"类型"一栏写"快照版（标签）"，
二进制 `--version` 显示 `Gullix-core v0.26.12aw (commit 18e6c29, ...)`。

判定的细节：

- `v0.26.12aw`、`v0.26.12_snap2`、`v0.26.12.aw` —— **快照**（非 SemVer，无法比较大小）。
- `v0.26.12-aw1`、`v0.26.12-rc.1` —— **候选版**（本身是合法 SemVer，按预发行处理）。
- `v0.26.12` —— **正式版**。

### 如果想让开发版也带 `aw`

把 `version/version.go` 的 `const Base` 写成 `0.26.12aw`，之后每次推 main 就是
`v0.26.12aw.<运行号>+g<sha>`。代价是这条开发线的版本号不再是 SemVer，不能参与
大小比较，`next patch` 只会用数字前缀（`0.26.12` → `0.26.13`）。更推荐的做法是
`Base` 保持 `0.26.12`，`aw` 只出现在快照标签上。

## 运行时查看

```bash
gullix-core --version     # 也不接受 config/ 缺失影响，先于日志/配置初始化返回
# Gullix-core v0.1.0-dev.128+g18e6c29 (commit 18e6c29, built 2026-12-07T04:00:00Z, go1.27.0, linux/arm)
```

- 启动日志第一行：`核心启动: Gullix-core v... (...)`
- TUI 状态栏左下角：`Gullix Console v0.1.0-dev.128`（去掉 `+` 元数据）
- 解包后的 `BUILD_INFO.txt` 与 `checksums.sha256` 记录版本、提交、构建时间与哈希

## 发布流程

### 正式版本（推荐按里程碑打）

```bash
# 1. 确认 main 是待发布的代码
git switch main && git pull

# 2. 打标签（下一个版本号可以让脚本算）
scripts/version.sh next patch     # v0.1.1（minor / major 同理）
git tag -a v0.1.1 -m "Gullix-core v0.1.1"
git push origin v0.1.1
```

推送标签后 `Release` 工作流会：编译 3 个目标 → 校验注入的版本号 →
生成 tar.gz/zip 与 SHA-256 → 创建**正式（非预发行）** GitHub Release。

### 开发版（每次推 main 自动）

正常 `git push origin main` 即可。工作流自动：

1. 解析出 `v0.1.0-dev.<run_number>+g<sha>`；
2. 按该版本号注入并编译 linux-amd64 / linux-armv7 / windows-amd64；
3. 断言 `--version` 输出里确实带着这个版本号和提交号（版本注入失败会直接失败）；
4. 创建/更新 **预发行** Release，标签为 `v0.1.0-dev.<run_number>-g<sha>`，
   说明里列出自上一个正式标签以来的提交与校验和。

因此 GitHub 的 Releases 页面每推一次 main 就多一条带版本号的记录，提交列表
之外有了可下载、可回溯的版本轨迹。

## 手动构建

```powershell
# Windows
set GULLIX_VERSION=v0.1.1-dev.7
go build -trimpath -ldflags "-X core/version.version=%GULLIX_VERSION% -X core/version.commit=%SHA% -X core/version.date=%DATE%" .
```

```bash
# Linux / macOS
GULLIX_VERSION=v0.1.1-dev.7 go build -trimpath \
  -ldflags "-X core/version.version=$(scripts/version.sh) -X core/version.commit=$(git rev-parse --short=7 HEAD)" .
```

不指定也完全可以：`go build . && ./gullix-core --version` 会用 `Base` + VCS 信息。

## 文件职责

| 文件 | 作用 |
| --- | --- |
| `version/version.go` | `const Base`、注入变量、`Info` 与格式化；本地回退到 VCS 信息 |
| `scripts/version.sh` | 唯一一份版本推导实现：本地查询、CI 输出、`next` 计算 |
| `scripts/protogen.sh` | 重新生成 `core_grpc` / `jetty_grpc` 的 protobuf 代码（补版权头、统一行尾） |
| `.github/workflows/release.yml` | 解析版本 → 编译 → 断言注入 → 打包 → 发布 Release |
| `.github/workflows/go.yml` | 每次推送/PR 的构建与测试（CI） |
| `docs/versioning.md` | 本文档 |

## 常见问题

**Q：为什么两个工作流都要跑测试？**
`CI` 负责"每次推送都能编译且测试通过"；`Release` 里的测试是发布关卡，
避免把红着的 main 发成安装包。

**Q：预发行标签会不会让 `git describe` 选错基线？**
不会。所有版本推导都带 `--match 'v[0-9]*' --exclude '*-dev.*'`，只看正式标签。

**Q：`+g<sha>` 会让工具排序出错吗？**
SemVer 规定构建元数据不参与优先级比较，`v0.1.0-dev.128+gabc` 与
`v0.1.0-dev.128+gdef` 同级，正合适。

**Q：`0.26.12aw` 为什么不是 SemVer，还能用吗？**
能。SemVer 要求补丁号是纯数字、后缀用 `-` `+` 分隔，`12aw` 两者都不满足，
所以它被当作一次性快照：允许发布，但永远排在正式版之前且不可比较。
要参与比较就写 `v0.26.12-aw1`。

**Q：仓库里标签太多怎么办？**
预发行版只是普通标签，可随时删除（`gh release delete` 会自动清理资产）。
如果不想每次推送都留一条 Release，把 `release.yml` 的 `on.push.branches`
去掉、只保留 `tags`，开发版则仅作为 Actions 产物存在。

**Q：桌面端、其他节点怎么判断核心版本？**
三种都可以，按场景选：

| 场景 | 方式 |
| --- | --- |
| 进程外、离线 | `gullix-core --version` 或 `BUILD_INFO.txt` |
| 桌面端（本机） | `CoreEngine.GetVersion` → `GetVersionResponse`（`core_api.proto`） |
| 其他节点（已建立控制连接） | `ControlService.GetVersion` → `VersionInfo`（`jetty_grpc.proto`） |

两个 RPC 都直接由 `core/version.Current()` 填充，字段一一对应 `version.Info`：
`Version`、`Commit`、`Date`、`Go`、`Platform`、`Dirty`。不存在第二份版本字符串，
`-ldflags` 注入失败时它们会一起回退到 VCS 信息。

**Q：改了 proto 之后怎么重新生成？**
`bash scripts/protogen.sh`。脚本用 `paths=source_relative` 生成，自动补 AGPL
版权头，并在 `core.autocrlf=true` 的 Windows 检出上转换行尾，避免整文件 diff。
两个 proto 的 `go_package` 已经与 module 路径（`core/...`）对齐，可以直接生成。

**Q：旧脚本 `scripts/version.bat`（本地打包流水线）会冲突吗？**
它优先读仓库根的 `VERSION` 文件，没有则回退 `git describe`。本文档方案不再
维护 `VERSION` 文件，所以它取到的就是标签或 `0.0.0-<hash>`；要统一，直接让
它调用 `bash scripts/version.sh` 即可（该脚本是本地工具，不在版本库中）。
