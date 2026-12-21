package wacall

import (
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

// The group handler sees every event first, and must leave 1:1 video alone.
func TestVideoControlsReachDirectCalls(t *testing.T) {
	l := login(t)
	l.EnableVideo()
	l.OnGroup(callmedia.GroupHandlers{Wanted: func(string) bool { return true }})
	c := bind(t, l, true)
	ev := &events.UnknownCallEvent{Node: &waBinary.Node{Tag: "call", Content: []waBinary.Node{{Tag: "video"}}}}
	l.handle(ev)
	if len(c.controls) != 1 || <-c.controls != ev {
		t.Fatal("video control lost")
	}
	l.Close()
	g := login(t)
	defer g.Close()
	g.EnableVideo()
	group, err := g.reserveGroup(true, testGroup)
	if err != nil {
		t.Fatal(err)
	}
	if group.controls != nil {
		t.Fatal("group call offers video")
	}
}
