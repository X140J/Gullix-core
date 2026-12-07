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

package version

import (
	"io"
	"os"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// semverRE 是 https://semver.org 的宽松形式：允许 v 前缀与构建元数据。
var semverRE = regexp.MustCompile(`^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$`)

// strictBaseRE 判断 Base 是否为需要参与 SemVer 比较的开发线。
var strictBaseRE = regexp.MustCompile(`^\d+\.\d+\.\d+$`)

func TestCurrentIsSemverAndTracksPlatform(t *testing.T) {
	got := Current()

	if !strings.HasPrefix(got.Version, "v"+Base) {
		t.Fatalf("未注入时版本号应以 v%s 开头，实际 %q", Base, got.Version)
	}
	// Base 是快照线（如 0.26.12aw）时不可能满足 SemVer，此时只要求前缀一致。
	if strictBaseRE.MatchString(Base) && !semverRE.MatchString(got.Version) {
		t.Fatalf("版本号不是合法 SemVer：%q", got.Version)
	}
	if got.Go != runtime.Version() {
		t.Fatalf("Go 版本不匹配：%q != %q", got.Go, runtime.Version())
	}
	if want := runtime.GOOS + "/" + runtime.GOARCH; got.Platform != want {
		t.Fatalf("平台信息不匹配：%q != %q", got.Platform, want)
	}
	if got.Full() == "" {
		t.Fatal("Full() 不能为空")
	}
}

func TestInjectedVersionWins(t *testing.T) {
	restore := save()
	defer restore()

	version, commit, date = "v1.2.3-rc.1", "abcdef0123456789", "2026-12-07T04:00:00Z"

	got := Current()
	if !got.Injected {
		t.Fatal("注入的版本号必须标记 Injected=true")
	}
	if got.Version != "v1.2.3-rc.1" {
		t.Fatalf("注入值被改写：%q", got.Version)
	}
	if got.Commit != "abcdef0" {
		t.Fatalf("提交号应截断为 7 位，实际 %q", got.Commit)
	}
	if got.Short() != "v1.2.3-rc.1" {
		t.Fatalf("Short() = %q", got.Short())
	}
	if got.Date != "2026-12-07T04:00:00Z" {
		t.Fatalf("构建时间被改写：%q", got.Date)
	}
	if !strings.Contains(got.Full(), "v1.2.3-rc.1") || !strings.Contains(got.Full(), "commit abcdef0") {
		t.Fatalf("Full() 描述不完整：%q", got.Full())
	}
}

func TestFallbackUsesBaseAndVCS(t *testing.T) {
	restore := save()
	defer restore()

	version, commit, date = "", "", ""

	got := Current()
	if got.Injected {
		t.Fatal("未注入时 Injected 必须为 false")
	}
	if !strings.HasPrefix(got.Version, "v"+Base) {
		t.Fatalf("回退版本号应以 v%s 开头，实际 %q", Base, got.Version)
	}

	// 在 git 工作区内编译时 Go 会写入 vcs.revision；构建元数据必须带上它。
	if got.Commit != "" && !strings.Contains(got.Version, "+g"+got.Commit) {
		t.Fatalf("构建元数据缺少提交号：version=%q commit=%q", got.Version, got.Commit)
	}
	// -dirty 属于预发布段，必须出现在 +g<sha> 之前，否则不是合法 SemVer。
	if i := strings.Index(got.Version, "+"); i >= 0 && strings.Contains(got.Version[i:], "-dirty") {
		t.Fatalf("dirty 标记位置非法：%q", got.Version)
	}
	if strictBaseRE.MatchString(Base) && !semverRE.MatchString(got.Version) {
		t.Fatalf("回退版本号不是合法 SemVer：%q", got.Version)
	}
}

func TestShortSHA(t *testing.T) {
	cases := map[string]string{
		"":                 "",
		"abc":              "abc",
		"18e6c29":          "18e6c29",
		"18e6c29aabbccdde": "18e6c29",
	}
	for in, want := range cases {
		if got := shortSHA(in); got != want {
			t.Fatalf("shortSHA(%q) = %q, want %q", in, got, want)
		}
	}
}

func save() func() {
	v, c, d := version, commit, date
	return func() { version, commit, date = v, c, d }
}

func TestPrintIfRequested(t *testing.T) {
	if PrintIfRequested(nil) {
		t.Fatal("无参数时不应当视为版本查询")
	}
	if PrintIfRequested([]string{"--config", "x"}) {
		t.Fatal("无关参数不应当视为版本查询")
	}

	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	defer func() { os.Stdout = old }()

	handled := PrintIfRequested([]string{"--version"})
	if !handled {
		t.Fatal("--version 应当被识别")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(out); !strings.Contains(got, "Gullix-core v") {
		t.Fatalf("输出不像版本行：%q", got)
	}
}
