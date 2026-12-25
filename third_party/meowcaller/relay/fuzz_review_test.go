package relay

import "testing"

func FuzzReviewRelayUnwrap(f *testing.F) {
	f.Add([]byte{9, 2, 0, 0, 0, 0, 0, 0, 0x80, 0x78, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		p, _, valid := UnwrapGroupForwardingPacket(data)
		if valid {
			ClassifyRelayPacket(p)
		}
	})
}
