package rtccall

import (
	"bytes"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/callvideo"
)

// cameraRTP assembles single NAL units and FU-A fragments itself. Its
// pictures must match those from Pion's depacketizer.
func TestCameraAssemblyMatchesPion(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 10))
	stream := callmedia.NewVideoStream()
	a := cameraRTP{stream: stream}
	var ref callvideo.H264
	var seq uint16
	var ts uint32
	for i := range 200 {
		// An IDR picture with parameter sets, as one access unit.
		var au []byte
		for _, nal := range [][]byte{{0x67, 0x42, 0xc0, 0x1f}, {0x68, 0xce, 0x3c, 0x80}, append([]byte{0x65}, make([]byte, 1+rng.IntN(30000))...)} {
			for k := 1; k < len(nal); k++ {
				if k > 4 {
					nal[k] = byte(1 + rng.IntN(255)) // no start codes
				}
			}
			au = append(append(au, 0, 0, 0, 1), nal...)
		}
		payloads := (&codecs.H264Payloader{}).Payload(uint16(200+rng.IntN(1200)), au)
		var depack codecs.H264Packet
		var want []byte
		for k, payload := range payloads {
			out, err := depack.Unmarshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, out...)
			seq++
			a.push(&rtp.Packet{Header: rtp.Header{SequenceNumber: seq, Timestamp: ts, Marker: k == len(payloads)-1}, Payload: payload})
		}
		ts += 3000
		wantFrame := ref.Frame(want, time.Second/30, 0)
		select {
		case f := <-stream.Frames():
			if !bytes.Equal(f.Data, wantFrame.Data) || f.Key != wantFrame.Key {
				t.Fatalf("picture %d: %d bytes, want %d", i, len(f.Data), len(wantFrame.Data))
			}
		default:
			t.Fatalf("picture %d was not assembled", i)
		}
	}
}
