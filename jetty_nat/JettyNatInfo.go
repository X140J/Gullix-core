package JettyNat

import (
	"context"

	"core/jetty_grpc"

	"net"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

type Info struct {
	Status      string
	Mod         int
	Name        string
	PublicKey   string
	master      *Info
	Addr        net.Addr
	tunAddr     net.IP
	grpcClient  jetty_grpc.ControlServiceClient
	connectTime time.Time
	activeTime  time.Duration
	quic        QuicConnection
	mu          sync.Mutex
	reconnectMu sync.Mutex
	Forwards    map[string]*Forward
}

type ForwardInfo struct {
	LAddr string `json:"LAddr"`
	RAddr string `json:"RAddr"`
	Proto string `json:"Proto"`
}

type QuicConnection struct {
	Conn          *quic.Conn
	ControlStream *quic.Stream
	DataStream    map[uint64]*quic.Stream
	WaitStream    map[uint64]chan *quic.Stream
	DataStreamID  uint64
	Cancel        context.CancelCauseFunc
}

const (
	JettyConnectType        = "JettyConnect"
	JettyConnectRequestType = "JettyConnectRequest"
)

func (info *Info) GetName() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.Name
}
