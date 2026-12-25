package srtp

import "testing"

func FuzzReviewSrtp(f *testing.F) {
	f.Add([]byte{0x80, 200, 0, 6, 0, 0, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18})
	key := make([]byte, 32)
	sf, err := NewSframeSession(key, "1@lid", "2@lid")
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var keys E2eSrtpKeys
		UnprotectSrtcp(&keys, 1, data)
		sf.Decrypt(data)
		parseSframeHeader(data)
		ProtectSrtcp(&keys, 1, 1, data)
	})
}
