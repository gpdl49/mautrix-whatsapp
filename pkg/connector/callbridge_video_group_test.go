package connector

import (
	"testing"
)

// A video offer in a group must take the group path, whatever methods it has.
func TestVideoStaysOutOfGroupCalls(t *testing.T) {
	f := &videoCalls{fakeCalls: testCalls(t, testCallStore(t), "one")}
	f.r.cfg.Video = true
	f.r.wa, f.r.mx = f, f
	c := &bridgedCall{run: f.r, peer: familyGroup.String(), video: true}
	c.matrix, c.whatsapp = cameraLeg{fakeCallLeg: fakeLeg()}, cameraLeg{fakeCallLeg: fakeLeg()}
	c.offer = videoOffer{f.wa, f}
	if _, err := c.ringMatrix(t.Context()); err != nil || f.rangVideo {
		t.Fatal("rang with video", err)
	}
	c.startVideo(t.Context())() // cameraLeg would panic on its nil function
	close(f.wa.answer)
	if _, err := c.answerWA(t.Context()); err != nil || f.answeredVideo {
		t.Fatal("answered with video", err)
	}
	f.r.stop() // reserve must drop the flag even before it refuses the call
	c = &bridgedCall{peer: familyGroup.String(), video: true}
	if f.r.reserve(c) || c.video {
		t.Fatal("group call kept its video flag")
	}
}
