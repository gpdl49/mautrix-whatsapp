package stun

import "testing"

func FuzzReviewStunParsers(f *testing.F) {
	f.Add([]byte{0x01, 0x13, 0, 8, 0x21, 0x12, 0xa4, 0x42, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 0, 9, 0, 4, 0, 0, 4, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		ParseStunAttributes(data)
		ParseStunErrorCode(data)
		IsWhatsappPong(data, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
		IsAllocateOrBindingSuccess(data)
		IsAllocateError(data)
		StunTransactionID(data)
	})
}
