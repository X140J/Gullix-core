package tun

import "atomicgo.dev/isadmin"

func IsAdmin() bool {
	return isadmin.Check()
}
