package JettyNat

import (
	"context"
	"core/jetty_grpc"
	"testing"
	"time"
)

func TestForwardNodeCancellationRemovesTargetRegistration(t *testing.T) {
	customer, master := forwardTestLink(t)
	nodeCtx, cancel := context.WithCancel(customer.ctx)
	defer cancel()
	customer.ctx = nodeCtx
	f := &Forward{Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: "127.0.0.1:0"}}
	id, err := customer.StartForward(f)
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	cancel()
	deadline := time.Now().Add(time.Second)
	for len(customer.snapshotForwards()) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("parent cancellation left canceled target forward registered")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestForwardStopAtCancellationRecordLimitStillStops(t *testing.T) {
	customer, master := forwardTestLink(t)
	f := &Forward{Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: "127.0.0.1:0"}}
	id, err := customer.StartForward(f)
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	master.forwardSetupMu.Lock()
	master.stoppedForwards = make(map[string]time.Time)
	for n := range 4096 {
		master.stoppedForwards[time.Unix(int64(n), 0).String()] = time.Now().Add(time.Minute)
	}
	master.forwardSetupMu.Unlock()
	if _, err := (&jettyControlServer{info: master}).StopForward(context.Background(), &jetty_grpc.ForwardRespown{ForwardId: []byte(id)}); err != nil {
		t.Fatal(err)
	}
	if remote.ctx.Err() == nil {
		t.Fatal("record limit prevented cancellation")
	}
}
