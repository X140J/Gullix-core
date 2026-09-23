package JettyNat

import (
	"fmt"
	"time"

	"core/logger"

	"github.com/quic-go/quic-go"
)

func (m *NatInfoManager) Register(conn *quic.Conn, mod int, master *Info) (info *Info, err error) {
	defer func() {
		if err != nil {
			logger.Sugar.Error("已拒绝连接: ", err)

			if info != nil {
				info.mu.Lock()
				info.Status = "Offline"
				info.mu.Unlock()
			}

			if conn != nil {
				conn.CloseWithError(400, err.Error())
			}
			return
		}
	}()

	remoteAddr := conn.RemoteAddr()

	remoteID := remoteAddr.String()
	ip, err := m.TunIPPool.Acquire(remoteID)
	if err != nil {
		// 之前这里忽略了错误，导致 ip 为 nil 时后续 tunAddr.String() 会 panic
		return nil, fmt.Errorf("分配虚拟 IP 失败: %w", err)
	}

	m.mu.Lock()
	info, ok := m.jetty[remoteID]
	if !ok {
		info = &Info{
			Name:    remoteID,
			Addr:    remoteAddr,
			master:  master,
			Mod:     mod,
			tunAddr: ip,
		}
		m.jetty[remoteID] = info
	}

	info.Status = "Handshaking"
	info.connectTime = time.Now()
	info.quic = QuicConnection{
		Conn:       conn,
		DataStream: make(map[uint64]*quic.Stream),
		WaitStream: make(map[uint64]chan *quic.Stream),
	}
	m.mu.Unlock()

	ch := make(chan error, 1)
	err = info.startControlStream(ch)
	if err != nil {
		logger.Sugar.Error("StartControlStream failed:", err)
		return info, err
	}

	select {
	case err := <-ch:
		if err != nil {
			m.mu.Lock()
			info.Status = "Offline"
			m.mu.Unlock()
			return info, err
		}
	case <-time.After(15 * time.Second):
		m.mu.Lock()
		info.Status = "Offline"
		m.mu.Unlock()
		err = fmt.Errorf("StartControlStream failed: %s", "Timeout")
		return info, err
	}

	err = info.checkInfo()
	if err != nil {
		return info, err
	}

	info.SetStatus("Online")
	logger.Sugar.Infoln("peer connected:", info.Name)
	go info.watchConn(conn)

	go func() {
		his := ExtractToHistory(info)
		// 必须使用局部变量：写入命名返回值 err 会与调用方产生数据竞争
		if err := his.SaveHistoryToTmpJSON(); err != nil {
			logger.Sugar.Error(err)
		}
		SendNewConnectCh(info)
	}()

	return info, nil
}
