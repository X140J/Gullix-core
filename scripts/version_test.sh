#!/usr/bin/env bash
#
# scripts/version.sh 的自测：断言版本推导规则没有漂移。
# 用法：bash scripts/version_test.sh   （CI 也会跑）
set -uo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
script="$root/scripts/version.sh"
pass=0
fail=0
tmp=

cleanup() {
	if [[ -n $tmp && -d $tmp ]]; then
		rm -rf "$tmp"
	fi
}
trap cleanup EXIT

ok() {
	pass=$((pass + 1))
	printf 'ok   %s\n' "$1"
}
bad() {
	fail=$((fail + 1))
	printf 'FAIL %s\n     期望: %s\n     实际: %s\n' "$1" "$2" "$3"
}
expect() {
	if [[ $2 == "$3" ]]; then
		ok "$1"
	else
		bad "$1" "$2" "$3"
	fi
}
field() { # field <name> <ci-output>
	printf '%s\n' "$2" | sed -n "s/^$1=//p"
}

# 每个用例都先把可能被外部导出的变量清掉，保证结果只由用例本身决定。
V() {
	env -u GULLIX_VERSION -u GULLIX_DIRTY -u GITHUB_RUN_NUMBER \
		-u GITHUB_REF_TYPE -u GITHUB_REF_NAME -u TAG \
		"$@" bash "$script" ci 2>/dev/null
}

# --- 标签：正式版 / 候选版 / 快照版 -------------------------------------
out=$(V GULLIX_DIRTY=0 GITHUB_REF_TYPE=tag GITHUB_REF_NAME=v1.2.3)
expect "正式标签 v1.2.3 -> version" "v1.2.3" "$(field version "$out")"
expect "正式标签 v1.2.3 -> tag" "v1.2.3" "$(field tag "$out")"
expect "正式标签 v1.2.3 -> prerelease" "false" "$(field prerelease "$out")"
expect "正式标签 v1.2.3 -> snapshot" "0" "$(field snapshot "$out")"

out=$(V GULLIX_DIRTY=0 GITHUB_REF_TYPE=tag GITHUB_REF_NAME=v1.2.3-rc.1)
expect "候选标签 v1.2.3-rc.1 -> prerelease" "true" "$(field prerelease "$out")"
expect "候选标签 v1.2.3-rc.1 -> snapshot" "0" "$(field snapshot "$out")"

out=$(V GULLIX_DIRTY=0 GITHUB_REF_TYPE=tag GITHUB_REF_NAME=v0.26.12aw)
expect "快照标签 v0.26.12aw -> version" "v0.26.12aw" "$(field version "$out")"
expect "快照标签 v0.26.12aw -> tag" "v0.26.12aw" "$(field tag "$out")"
expect "快照标签 v0.26.12aw -> snapshot" "1" "$(field snapshot "$out")"
expect "快照标签 v0.26.12aw -> prerelease" "true" "$(field prerelease "$out")"

out=$(V GULLIX_DIRTY=0 GITHUB_REF_TYPE=tag GITHUB_REF_NAME=0.26.12aw)
expect "无 v 前缀快照标签 -> version 补 v" "v0.26.12aw" "$(field version "$out")"
expect "无 v 前缀快照标签 -> tag 保持原样" "0.26.12aw" "$(field tag "$out")"

# 连字符后缀本身是合法 SemVer，按候选版处理，不算快照。
out=$(V GULLIX_DIRTY=0 GITHUB_REF_TYPE=tag GITHUB_REF_NAME=v0.26.12-aw1)
expect "连字符后缀是合法 SemVer -> snapshot" "0" "$(field snapshot "$out")"
expect "连字符后缀 -> prerelease" "true" "$(field prerelease "$out")"

out=$(V GULLIX_DIRTY=0 GITHUB_REF_TYPE=tag GITHUB_REF_NAME=v0.26.12_snap2)
expect "下划线快照标签 -> snapshot" "1" "$(field snapshot "$out")"

out=$(V GULLIX_VERSION=2.0.0 GULLIX_DIRTY=0)
expect "GULLIX_VERSION 优先" "v2.0.0" "$(field version "$out")"

# --- 非法标签必须失败 ---------------------------------------------------
if V GULLIX_DIRTY=0 GITHUB_REF_TYPE=tag GITHUB_REF_NAME=v1.2 >/dev/null; then
	bad "非法标签 v1.2 应当失败" "非零退出" "0"
else
	ok "非法标签 v1.2 被拒绝"
fi

# --- 开发版（main 每次推送） --------------------------------------------
out=$(V GULLIX_DIRTY=0 GITHUB_RUN_NUMBER=7 GITHUB_REF_TYPE=branch GITHUB_REF_NAME=main)
ver=$(field version "$out")
case $ver in
*".7+g"*) ok "开发版带运行号与提交号（$ver）" ;;
*) bad "开发版带运行号与提交号" "包含 .7+g" "$ver" ;;
esac
expect "开发版 -> prerelease" "true" "$(field prerelease "$out")"
expect "开发版 -> snapshot" "0" "$(field snapshot "$out")"
case $(field tag "$out") in
*g[0-9a-f][0-9a-f][0-9a-f]*) ok "开发版标签带提交号" ;;
*) bad "开发版标签带提交号" "-g<sha> 结尾" "$(field tag "$out")" ;;
esac

out=$(V GULLIX_DIRTY=1 GITHUB_RUN_NUMBER=7)
case $(field version "$out") in
*"-dirty+g"*) ok "脏工作区标记 -dirty" ;;
*) bad "脏工作区标记 -dirty" "包含 -dirty+g" "$(field version "$out")" ;;
esac

if V GULLIX_DIRTY=2 >/dev/null 2>&1; then
	bad "非法 GULLIX_DIRTY 应当失败" "非零退出" "0"
else
	ok "非法 GULLIX_DIRTY 被拒绝"
fi

if V GULLIX_DIRTY=0 nosuchmode >/dev/null 2>&1; then
	bad "未知子命令应当失败" "非零退出" "0"
else
	ok "未知子命令被拒绝"
fi

# --- 在临时仓库里验证标签基线 ------------------------------------------
tmp="$root/dist/version-test.$$"
mkdir -p "$tmp/scripts" "$tmp/version"
cp "$script" "$tmp/scripts/version.sh"
cp "$root/version/version.go" "$tmp/version/version.go"
if (cd "$tmp" && git init -q &&
	git config user.email version-test@example.invalid &&
	git config user.name version-test &&
	git add -A && git commit -qm init &&
	git tag v1.0.0 && git tag v1.0.0-dev.9-gdeadbee); then

	next=$("$tmp/scripts/version.sh" next patch)
	expect "next patch 忽略开发标签" "v1.0.1" "$next"
	expect "next minor" "v1.1.0" "$("$tmp/scripts/version.sh" next minor)"
	expect "next major" "v2.0.0" "$("$tmp/scripts/version.sh" next major)"

	out=$(env -u GULLIX_DIRTY -u GITHUB_RUN_NUMBER -u GITHUB_REF_TYPE -u GITHUB_REF_NAME \
		bash "$tmp/scripts/version.sh" ci)
	case $(field version "$out") in
	*".0+g"*) ok "无运行号时回退为提交数 0" ;;
	*) bad "无运行号时回退为提交数 0" "包含 .0+g" "$(field version "$out")" ;;
	esac
else
	bad "临时仓库初始化" "成功" "git init/tag 失败"
fi

printf '\n%d 通过, %d 失败\n' "$pass" "$fail"
if [[ $fail -ne 0 ]]; then
	exit 1
fi
