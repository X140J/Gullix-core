#!/usr/bin/env bash
#
# 计算 Gullix-core 的版本号。本地与 GitHub Actions 共用这一份规则，
# 避免两处实现漂移。
#
# 版本号只有一个事实来源：git 标签。
#   1. GULLIX_VERSION 非空        -> 直接使用（用于手工构建）
#   2. 推送标签                  -> 标签名即版本号：
#        v1.2.3 / v1.2.3-rc.1      严格 SemVer，正式/候选发布
#        v0.26.12aw / v0.26.12-snap2  快照版（非 SemVer，按快照发布）
#   3. 其它（main 每次推送 / 本地）-> v<Base>-dev.<运行号>+g<提交号>（开发版）
#
# 用法：
#   scripts/version.sh                 打印完整版本号
#   scripts/version.sh get             同上
#   scripts/version.sh ci              输出 GitHub Actions 需要的 key=value
#   scripts/version.sh next patch      打印下一个正式版本号（patch|minor|major）
#
# 环境变量：
#   GULLIX_VERSION   显式版本号，优先级最高
#   GITHUB_RUN_NUMBER / GITHUB_REF_TYPE / GITHUB_REF_NAME  由 Actions 提供
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
mode=${1:-get}

# g 在仓库根目录执行 git。用 cd 而不是 git -C：Windows/MSYS 不会把
# /f/... 这类路径翻译给原生的 git.exe，git -C 会直接失败。
g() { (cd "$root" && git "$@"); }

fail() {
	printf '版本号错误：%s\n' "$1" >&2
	exit 1
}

# Base 是开发线基线，写在 version/version.go 里，Go 与脚本共用同一处。
base=$(sed -n 's/^const Base = "\([^"]*\)".*$/\1/p' "$root/version/version.go" | head -1)
if [[ -z $base ]]; then
	fail "无法从 version/version.go 读取 Base"
fi
# Base 允许两种写法：
#   0.26.12     语义化开发线（推荐）
#   0.26.12aw   快照开发线：后段不参与 SemVer 比较，只作为快照标识
if [[ ! $base =~ ^[0-9]+\.[0-9]+\.[0-9]+$ && ! $base =~ ^[0-9]+\.[0-9]+\.[0-9]+[._-]?[0-9A-Za-z][0-9A-Za-z._-]*$ ]]; then
	fail "Base 必须是 x.y.z 或快照形式（如 0.26.12aw），实际：$base"
fi
base_strict=0
if [[ $base =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
	base_strict=1
fi

sha=$(g rev-parse --short=7 HEAD 2>/dev/null || true)
if [[ -z $sha ]]; then
	sha=unknown
fi

# GULLIX_DIRTY 可显式指定（0/1）；CI 的检出是干净的，这里自然为 0。
dirty=${GULLIX_DIRTY:-}
if [[ -z $dirty ]]; then
	if [[ -n $(g status --porcelain 2>/dev/null || true) ]]; then
		dirty=1
	else
		dirty=0
	fi
fi
[[ $dirty == 0 || $dirty == 1 ]] || fail "GULLIX_DIRTY 只能是 0 或 1：$dirty"

# 只认正式发布标签，忽略 CI 自动生成的 v*-dev.* 预发行标签。
last_release_tag() {
	g describe --tags --abbrev=0 --match 'v[0-9]*' --exclude '*-dev.*' 2>/dev/null || true
}

ref_type=${GITHUB_REF_TYPE:-}
ref_name=${GITHUB_REF_NAME:-}
if [[ -z $ref_type && -n ${TAG:-} ]]; then
	ref_type=tag
	ref_name=$TAG
fi

version=
if [[ -n ${GULLIX_VERSION:-} ]]; then
	version=${GULLIX_VERSION}
elif [[ $ref_type == tag ]]; then
	version=${ref_name}
fi

if [[ -n $version ]]; then
	# 标签名就是版本号，不再附加任何构建元数据。
	# 记住用户实际推送的标签名：0.26.12aw 与 v0.26.12aw 都能用，
	# 但 Release 必须落在用户自己那个标签上，不能另造一个 v 前缀的。
	pushed=
	if [[ $ref_type == tag && -z ${GULLIX_VERSION:-} ]]; then
		pushed=$ref_name
	fi
	[[ $version == v* ]] || version="v$version"

	snapshot=0
	if [[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z]+(\.[0-9A-Za-z]+)*)?$ ]]; then
		: # 严格 SemVer
	elif [[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+[._-]?[0-9A-Za-z][0-9A-Za-z._-]*$ ]]; then
		# 快照：v0.26.12aw、v0.26.12-aw1、v0.26.12_snap2 …
		# 这类版本号不满足 SemVer，不能参与排序，只作为一次性快照发布。
		snapshot=1
	else
		fail "既不是 SemVer 也不是快照版本：$version（示例：v1.2.3、v1.2.3-rc.1、v0.26.12aw）"
	fi

	if [[ -n $pushed ]]; then
		tag=$pushed
	else
		tag=$version
	fi
	prerelease=false
	if [[ $snapshot == 1 || $tag == *-* ]]; then
		prerelease=true
	fi
else
	# 开发版本：运行号在仓库内单调递增，因此每次推送都是唯一版本号。
	run=${GITHUB_RUN_NUMBER:-}
	if [[ -z $run ]]; then
		last=$(last_release_tag)
		if [[ -n $last ]]; then
			run=$(g rev-list --count "$last..HEAD")
		else
			run=$(g rev-list --count HEAD 2>/dev/null || echo 0)
		fi
	fi
	# 标签里带提交号：即使运行号被重置也不会与旧标签撞车。
	if [[ $base_strict == 1 ]]; then
		version="v${base}-dev.${run}"
	else
		# 快照基线（如 0.26.12aw）：Baseline 原样保留，运行号追加一段。
		version="v${base}.${run}"
	fi
	tag="${version}-g${sha}"
	if [[ $dirty == 1 ]]; then
		version="${version}-dirty"
	fi
	version="${version}+g${sha}"
	prerelease=true
	snapshot=0
fi

# 文件名里不用 "+"：v0.1.0-dev.128-g18e6c29，避免 URL 与 shell 里反复转义。
asset=${version#v}
asset="v${asset/+/-}"

case $mode in
get)
	printf '%s\n' "$version"
	;;
ci)
	cat <<-EOF
		version=$version
		tag=$tag
		asset=$asset
		prerelease=$prerelease
		snapshot=$snapshot
		sha=$sha
		base=$base
	EOF
	;;
next)
	kind=${2:-patch}
	last=$(last_release_tag)
	last=${last:-v$base}
	# 允许从快照标签（v0.26.12aw）继续自增：只取前三位。
	if [[ ! $last =~ ^v?([0-9]+)\.([0-9]+)\.([0-9]+) ]]; then
		fail "最近的标签不是 x.y.z 形式：$last"
	fi
	major=${BASH_REMATCH[1]}
	minor=${BASH_REMATCH[2]}
	patch=${BASH_REMATCH[3]}
	case $kind in
	major)
		major=$((major + 1))
		minor=0
		patch=0
		;;
	minor)
		minor=$((minor + 1))
		patch=0
		;;
	patch)
		patch=$((patch + 1))
		;;
	*)
		fail "next 只接受 patch|minor|major"
		;;
	esac
	printf 'v%s.%s.%s\n' "$major" "$minor" "$patch"
	;;
*)
	fail "未知子命令：$mode（可用 get|ci|next）"
	;;
esac
