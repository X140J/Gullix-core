package JettyNat

import (
	"context"
)

func (info *Info) acceptInfo(ch chan error) (err error) {
	defer func() {
		ch <- err
		close(ch)
	}()

	req, err := info.grpcClient.GetPeerInfo(context.Background(), nil)
	if err != nil {
		return err
	} else if req.Success {
		info.mu.Lock()
		info.Name = req.Name
		info.PublicKey = req.PublicKey
		info.mu.Unlock()
	}
	M, ok := NatInfoMgr.GetByName(req.MasterName)
	if ok {
		info.mu.Lock()
		info.master = M
		info.mu.Unlock()
	}

	return nil
}
