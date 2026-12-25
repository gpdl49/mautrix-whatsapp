package rtccall

import (
	"bufio"
	"context"
	"io"
	"net"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

// The SDK half of TestDuplicateAfterReplacementRejoins: Room.Disconnect, which
// is all sfuConn.close does, leaves a signal join already in flight running
// until the connect timeout. The SDK's recovery worker uses the same join, and
// cancelling its context does not stop a WebSocket handshake either. keepSFU
// relies on the join ending within the connect timeout: sfuLateJoin is that
// timeout plus slack. This fails if the SDK holds a closed join for longer.
func TestSDKDisconnectLeavesJoinInFlight(t *testing.T) {
	silenceSDK()
	const connectTimeout = time.Second
	slack := defaultTimings.sfuLateJoin - sfuJoinTimeout
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	t.Cleanup(func() { ln.Close() })
	accepted := make(chan time.Time, 8)
	closed := make(chan time.Time, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				// A slow SFU: takes the request, does not answer.
				r := bufio.NewReader(c)
				_, _ = r.ReadString('\n')
				accepted <- time.Now()
				_, _ = io.Copy(io.Discard, r)
				closed <- time.Now()
				c.Close()
			}()
		}
	}()

	life, cancel := context.WithCancel(context.Background())
	defer cancel()
	room := lksdk.NewRoom(&lksdk.RoomCallback{})
	joined := make(chan error, 1)
	go func() {
		joined <- room.JoinWithContextAndToken(life, "ws://"+ln.Addr().String(), "eyJhbGciOiJIUzI1NiJ9.e30.x",
			lksdk.WithAutoSubscribe(false), lksdk.WithConnectTimeout(connectTimeout), lksdk.WithDisableRegionDiscovery())
	}()
	var dialed time.Time
	select {
	case dialed = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("the SDK did not dial")
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	done := make(chan struct{})
	go func() { defer close(done); defer func() { _ = recover() }(); room.Disconnect() }()
	select {
	case <-done:
	case <-time.After(connectTimeout + slack):
	}
	select {
	case c := <-closed:
		t.Logf("the in-flight join was dropped %v after Disconnect, %v after dialling",
			c.Sub(start).Round(10*time.Millisecond), c.Sub(dialed).Round(10*time.Millisecond))
		if c.Sub(dialed) > connectTimeout+slack {
			t.Errorf("the join outlived its connect timeout by more than sfuLateJoin allows")
		}
	case <-time.After(connectTimeout + slack + time.Second):
		t.Error("the join's connection was never closed")
	}
	cancel()
	<-joined
}
