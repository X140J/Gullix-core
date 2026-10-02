package tun

// Device 是跨平台的 TUN 设备接口
type Device interface {
	Read([]byte) (int, error)
	Write([]byte) (int, error)
	Close() error
	Name() string
}
