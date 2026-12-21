package wacall

import (
	"testing"

	mc "github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func TestVideoRotationSource(t *testing.T) {
	s := &videoSink{stream: callmedia.NewVideoStream(), log: zerolog.Nop()}
	enabled := func(n int) { s.state(mc.VideoState{Raw: signaling.VideoStateEnabled, Orientation: n}) }
	enabled(3)
	if s.orientation != 3 {
		t.Fatal("rotation from the video state was ignored")
	}
	s.SetOrientation(1)
	enabled(0)
	if s.orientation != 1 {
		t.Fatal("the video state replaced the rotation sent with the picture")
	}
	s.SetOrientation(0)
	if s.orientation != 0 {
		t.Fatal("rotation sent with the picture was ignored")
	}
}
