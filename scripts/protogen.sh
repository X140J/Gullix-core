#!/usr/bin/env bash
# 重新生成 core_grpc / jetty_grpc 的 Go protobuf 代码。
#
# 依赖：protoc、protoc-gen-go、protoc-gen-go-grpc 都在 PATH 中。
# 版本记录在生成文件头部的注释里，升级插件后请连带提交生成结果。
#
# 用法：bash scripts/protogen.sh
set -euo pipefail

cd "$(dirname "$0")/.."

PROTOC="${PROTOC:-protoc}"
for tool in "$PROTOC" protoc-gen-go protoc-gen-go-grpc; do
  command -v "$tool" >/dev/null 2>&1 || {
    echo "缺少 $tool，请先安装并加入 PATH（go install google.golang.org/protobuf/cmd/protoc-gen-go@latest）" >&2
    exit 1
  }
done

PROTOS=(jetty_grpc/jetty_grpc.proto core_grpc/core_api.proto)
TARGETS=(
  jetty_grpc/jetty_grpc.pb.go
  jetty_grpc/jetty_grpc_grpc.pb.go
  core_grpc/core_api.pb.go
  core_grpc/core_api_grpc.pb.go
)

# go_package 已经与磁盘目录（module core）对齐，因此可以用 source_relative，
# 生成结果直接落在 proto 所在目录。
"$PROTOC" -I . \
  --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  "${PROTOS[@]}"

# protoc 不会生成 AGPL 版权头，仓库里的 pb.go 都是生成后手工补上的，
# 这里统一补齐，避免每次重新生成都要再改一遍。
HEADER='// Copyright (C) 2026  X140J
//
// This file is part of Gullix-core and is licensed under the
// GNU Affero General Public License v3.0 or later.
// See <https://www.gnu.org/licenses/>.'

for f in "${TARGETS[@]}"; do
  if ! grep -q 'GNU Affero General Public License' "$f"; then
    tmp="$f.tmp"
    printf '%s\n\n' "$HEADER" > "$tmp"
    cat "$f" >> "$tmp"
    mv "$tmp" "$f"
  fi
done

# Windows 检出（core.autocrlf=true）用 CRLF，Linux 保持 LF，免得整文件 diff。
if [ "$(git config --get core.autocrlf || true)" = "true" ]; then
  for f in "${TARGETS[@]}"; do
    sed -i 's/\r*$/\r/' "$f"
  done
fi

echo "已重新生成：${TARGETS[*]}"
