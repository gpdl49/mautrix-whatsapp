package rtp

import (
	"testing"
	"time"
)

func FuzzReviewRtpParsers(f *testing.F) {
	f.Add([]byte{0x90, 0x61, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0xde, 0xbe, 0, 1, 0x30, 1, 0, 0})
	f.Add([]byte{0x80, 200, 0, 6, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0x81, 206, 0, 2, 0, 0, 0, 1, 0, 0, 0, 2})
	f.Fuzz(func(t *testing.T, data []byte) {
		h, ok := ParseRtpHeader(data)
		n, ok2 := RtpHeaderByteLength(data)
		if ok != ok2 {
			t.Fatalf("header parse disagreement")
		}
		if ok && n > len(data) {
			t.Fatalf("header len %d > %d", n, len(data))
		}
		_ = h
		RtpExtensionProfileAndData(data)
		ParseWhatsappVideoExtension(data)
		ParseRtcpSenderSsrc(data)
		ParseSenderReportTiming(data)
		RtcpRequestsKeyframe(data, 0x01020304)
		RtcpPayloadType(data)
		SplitAnnexB(data)
		AUHasIDR(data)
		IsOpusDtxPayload(data)
		IsOpusMlowSpeechPayload(data)
		IsOpusPrimingPayload(data)
		EstimateSrtpRtpWireBytes(data)
	})
}

// Each record: seq(2) flags(1) len(1) payload. Authenticated video peer input.
func FuzzReviewH264Reorder(f *testing.F) {
	f.Add([]byte{0, 1, 1, 3, 0x65, 1, 2, 0, 3, 0, 2, 0x7c, 0x85})
	f.Fuzz(func(t *testing.T, data []byte) {
		var r H264ReorderingAssembler
		now := time.Unix(1000, 0)
		for len(data) >= 4 {
			seq := uint16(data[0])<<8 | uint16(data[1])
			flags := data[2]
			n := int(data[3])
			data = data[4:]
			if n > len(data) {
				n = len(data)
			}
			payload := data[:n]
			data = data[n:]
			now = now.Add(time.Duration(flags>>1) * time.Millisecond)
			frames, _ := r.Push(now, seq, flags&1 == 1, payload)
			for _, fr := range frames {
				if len(fr) > maxAccessUnitBytes {
					t.Fatalf("AU %d bytes", len(fr))
				}
			}
			if len(r.held) > videoGapHoldMax+1 {
				t.Fatalf("held %d packets", len(r.held))
			}
		}
	})
}
