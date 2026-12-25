package rtccall

import (
	"bufio"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

// The SDK half of TestReviewDuplicateAfterReplacementEndsCall: Room.Disconnect,
// which is all sfuConn.close does, leaves a signal join that is already in
// flight running until the connect timeout (10 s in production). The SDK's
// recovery worker uses the same join. Cancelling the join's context does not
// stop a WebSocket handshake either (gorilla only applies its deadline), so a
// fix cannot rely on a per-connection context alone.
func TestReviewDisconnectLeavesJoinInFlight(t *testing.T) {
	silenceSDK()
	for _, how := range []string{"Disconnect", "context"} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Skip(err)
		}
		t.Cleanup(func() { ln.Close() })
		type conn struct {
			path   string
			closed time.Time
		}
		closed := make(chan conn, 8)
		accepted := make(chan struct{}, 8)
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func() {
					// A slow SFU: takes the request, does not answer yet.
					r := bufio.NewReader(c)
					line, _ := r.ReadString('\n')
					path, _, _ := strings.Cut(strings.TrimPrefix(line, "GET "), "?")
					accepted <- struct{}{}
					_, _ = io.Copy(io.Discard, r)
					closed <- conn{path, time.Now()}
					c.Close()
				}()
			}
		}()

		life, cancel := context.WithCancel(context.Background())
		room := lksdk.NewRoom(&lksdk.RoomCallback{})
		joined := make(chan error, 1)
		go func() {
			joined <- room.JoinWithContextAndToken(life, "ws://"+ln.Addr().String(), "eyJhbGciOiJIUzI1NiJ9.e30.x",
				lksdk.WithAutoSubscribe(false), lksdk.WithConnectTimeout(3*time.Second), lksdk.WithDisableRegionDiscovery())
		}()
		select {
		case <-accepted:
		case <-time.After(2 * time.Second):
			t.Fatal("the SDK did not dial")
		}
		time.Sleep(100 * time.Millisecond)
		start := time.Now()
		if how == "Disconnect" {
			done := make(chan struct{})
			go func() { defer close(done); defer func() { _ = recover() }(); room.Disconnect() }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
			}
		} else {
			cancel()
		}
		select {
		case c := <-closed:
			after := c.closed.Sub(start).Round(10 * time.Millisecond)
			t.Logf("%s: the signal join to %s was dropped after %v", how, c.path, after)
			if how == "Disconnect" && after > 500*time.Millisecond {
				t.Errorf("Disconnect left the in-flight join alive for %v: it would have joined had the SFU answered", after)
			}
			if how == "context" && after > 500*time.Millisecond {
				t.Logf("cancelling the join context also left the in-flight join alive for %v", after)
			}
		case <-time.After(6 * time.Second):
			t.Errorf("%s: the join's connection was never closed", how)
		}
		cancel()
		<-joined
		ln.Close()
	}
}
