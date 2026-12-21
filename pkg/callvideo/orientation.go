package callvideo

// WithOrientation adds H.264 display_orientation SEI without decoding the
// picture. The pinned LiveKit Go SDK does not negotiate the CVO extension.
// An SEI-unaware WebRTC renderer can still display the original picture.
func WithOrientation(au []byte, clockwise uint8) []byte {
	// H.264 D.1.27, payload type 47. No flips, rotation in units of
	// 1/65536 turn anticlockwise, repetition_period=0 (this picture only).
	angle := (-clockwise & 3) << 3
	sei := []byte{0, 0, 0, 1, 6, 47, 3, angle, 0, 0x14, 0x80}
	return append(sei, au...)
}
