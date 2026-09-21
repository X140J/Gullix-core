package JettyNat

import (
	"time"

	"core/logger"

	"github.com/quic-go/quic-go"
)

func (info *Info) watchConn(conn *quic.Conn) {
	ctx := conn.Context()

	// 启动后台心跳协程
	go func() {

		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				info.SetStatus("Offline")
				return
			case <-ticker.C:
				reqc := make(chan Msg, 1)
				errc := make(chan error, 1)
				go func() {
					req, err := info.ControlStreamRequest(Msg{
						Type: "ping",
					})
					if err != nil {
						errc <- err
						return
					}
					reqc <- req
				}()

				select {
				case <-reqc:
					info.SetStatus("Online")
					info.activeTime = time.Since(info.connectTime)
				case <-errc:
					info.SetStatus("Offline")
					return
				case <-time.After(2 * time.Second):
					info.SetStatus("Unknown")
				case <-ctx.Done():
					info.SetStatus("Offline")
					return
				}
			}
		}
	}()

	<-conn.Context().Done()

	SendNewDisconnectCh(info)

	info.mu.Lock()
	forwardsToStop := info.Forwards
	info.Forwards = make(map[string]*Forward)
	info.mu.Unlock()

	go func() {
		for _, f := range forwardsToStop {
			f.Stop()
		}
	}()

	logger.Sugar.Infoln("Conn closed:", conn.RemoteAddr())
}

func (info *Info) SetStatus(s string) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.Status = s
}
