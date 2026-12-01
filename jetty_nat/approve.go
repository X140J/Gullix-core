/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

package JettyNat

import (
	"context"
	"sync/atomic"
	"time"
)

// approveTimeout 是外部授权的最大等待时长。
// 未授权节点在超时、无订阅者或被拒绝时都会被拒绝接入。
var approveTimeout = 30 * time.Second

// effectiveApproveTimeout 读取配置的授权超时；未配置(<=0)时使用默认值。
func effectiveApproveTimeout(cfg *AppConfig) time.Duration {
	if cfg != nil && cfg.Common.AuthApproveTimeout > 0 {
		return time.Duration(cfg.Common.AuthApproveTimeout) * time.Second
	}
	return approveTimeout
}

// ApproveRequest 是一次节点身份授权的请求。
type ApproveRequest struct {
	PubKey string
	Name   string
	Addr   string
}

// ApproveResult 是授权结果。Write 表示放行并把公钥持久化进白名单。
type ApproveResult struct {
	Allow bool
	Write bool
}

// ConnApprover 由 engine 层注入，负责把授权请求转交给订阅者并等待裁决。
type ConnApprover interface {
	Approve(ctx context.Context, req ApproveRequest) (ApproveResult, error)
}

// connApprover 保存当前生效的授权端。通过 Set/Get 注入，
// 避免 jetty_nat 反向依赖 engine 包造成循环 import。
var connApprover atomic.Value

// SetConnApprover 注入授权端（由 engine 侧在构造 CoreGrpcServer 时调用）。
func SetConnApprover(a ConnApprover) {
	connApprover.Store(a)
}

// GetConnApprover 返回当前授权端；未注入时返回 nil。
func GetConnApprover() ConnApprover {
	v := connApprover.Load()
	if v == nil {
		return nil
	}
	a, _ := v.(ConnApprover)
	return a
}
