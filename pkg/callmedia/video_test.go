package callmedia

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestVideoLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewVideoStream()
		delta := VideoFrame{Data: []byte{1}}
		key := VideoFrame{Data: []byte{5}, Key: true}
		s.Push(delta)
		if len(s.Frames()) != 0 || len(s.Requests()) != 1 {
			t.Fatal("started with delta")
		}
		<-s.Requests()
		s.Push(key)
		for range 4 {
			s.Push(delta)
		}
		if len(s.Frames()) != 0 || len(s.Requests()) != 0 {
			t.Fatal("stale backlog or PLI storm")
		}
		time.Sleep(time.Second)
		s.Push(delta)
		if len(s.Requests()) != 1 {
			t.Fatal("did not request recovery")
		}
		s.Push(key)
		if got := <-s.Frames(); !got.Key {
			t.Fatal("lost keyframe")
		}
		s.Push(VideoFrame{Key: true, Data: make([]byte, MaxVideoBytes+1)})
		s.Push(delta)
		if len(s.Frames()) != 0 {
			t.Fatal("accepted oversize")
		}
		s.Push(key)
		s.Push(VideoFrame{Off: true})
		s.Push(delta)
		if len(s.Frames()) != 1 || !(<-s.Frames()).Off {
			t.Fatal("mute didn't flush")
		}
	})
}
