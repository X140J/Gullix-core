package tun

import "golang.org/x/sys/windows"

func IsAdmin() bool {
	var token windows.Token
	// 打开当前进程的访问令牌
	err := windows.OpenProcessToken(windows.CurrentProcess(), windows.TOKEN_QUERY, &token)
	if err != nil {
		return false
	}
	defer token.Close()

	// 检查令牌是否具有管理员提权状态
	return token.IsElevated()
}
