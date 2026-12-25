package callvideo

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

var (
	active        atomic.Int64
	ErrLimit      = errors.New("video encoder limit reached")
	errProtection = errors.New("could not protect bridge process")
	errFrame      = errors.New("invalid video frame")
)

// FFmpeg can take a while to load on a busy host, but not to encode a picture.
const (
	startTimeout = 3 * time.Second
	frameTimeout = time.Second
)

type dimensions struct{ w, h int }

func vp8Size(data []byte) (dimensions, error) {
	if len(data) < 10 || data[0]&1 != 0 || !bytes.Equal(data[3:6], []byte{0x9d, 1, 0x2a}) {
		return dimensions{}, errFrame
	}
	w := int(binary.LittleEndian.Uint16(data[6:])) & 0x3fff
	h := int(binary.LittleEndian.Uint16(data[8:])) & 0x3fff
	if w < 16 || h < 16 || max(w, h) > 1920 || min(w, h) > 1080 {
		return dimensions{}, errFrame
	}
	return dimensions{w, h}, nil
}

// The size of a WhatsApp picture isn't known here, so let FFmpeg fit it after
// rotation. The short side is at most height, the long side 16/9 of that.
func upright(turn uint8, height int) string {
	if height != 720 {
		height = 480
	}
	rotate := [4]string{"", "transpose=clock,", "hflip,vflip,", "transpose=cclock,"}[turn&3]
	fit := fmt.Sprintf("min(1,min(%d/max(iw,ih),%d/min(iw,ih)))", (height*16/9+1)&^1, height)
	return fmt.Sprintf("%sscale=w='trunc(iw*%s/2)*2':h='trunc(ih*%s/2)*2':flags=fast_bilinear", rotate, fit, fit)
}

func (d dimensions) scale(height int) string {
	if height != 720 {
		height = 480
	}
	width := (height*16/9 + 1) &^ 1
	if d.w < d.h {
		width, height = height, width
	}
	factor := min(1.0, float64(width)/float64(d.w), float64(height)/float64(d.h))
	return fmt.Sprintf("scale=%d:%d:flags=fast_bilinear", int(float64(d.w)*factor)&^1, int(float64(d.h)*factor)&^1)
}

// Encoder is owned by one camera worker. One input picture is outstanding
// at a time. No stdout read or stdin write can outlive the watchdog.
type Encoder struct {
	// h264 is set for WhatsApp pictures, which are turned clockwise by turn
	// quarters. Otherwise the input is VP8.
	h264    bool
	turn    uint8
	running uint8
	params  H264
	// pictures delivers converted WhatsApp pictures and closes when the process
	// ends. Phones may let the decoder hold some back, and FFmpeg drops
	// pictures it cannot decode, so unlike VP8 there isn't always one out for
	// each one in.
	pictures <-chan encoded
	quit     chan struct{}
	cmd      *exec.Cmd
	in       io.WriteCloser
	out      io.ReadCloser
	size     dimensions
	index    uint64
	reserved bool
}

// encoded is one converted WhatsApp picture and the index of the input
// picture it came from, taken from its FLV timestamp.
type encoded struct {
	au    []byte
	index uint64
}

// The IVF input has a time base of 1/30 s and an input picture's index as
// its timestamp. FLV timestamps are in milliseconds.
const ivfRate = 30

func pictureIndex(ms uint32) uint64 {
	return (uint64(ms)*ivfRate + 500) / 1000
}

func (e *Encoder) stop() {
	if e.quit != nil {
		close(e.quit)
		e.quit, e.pictures = nil, nil
	}
	if e.cmd != nil {
		_ = e.cmd.Process.Kill()
		_ = e.cmd.Wait()
		e.cmd = nil
	}
}

func (e *Encoder) Close() {
	e.stop()
	if e.reserved {
		active.Add(-1)
		e.reserved = false
	}
}

func (e *Encoder) start(ctx context.Context, size dimensions, opt callmedia.VideoOptions) error {
	e.stop()
	if !e.reserved {
		if active.Add(1) > int64(opt.MaxEncoders) {
			active.Add(-1)
			return ErrLimit
		}
		e.reserved = true
	}
	if err := protectParent(); err != nil {
		return fmt.Errorf("%w: %w", errProtection, err)
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		return err
	}
	codec, filter := "vp8", size.scale(opt.Height)
	if e.h264 {
		codec, filter = "h264", upright(e.turn, opt.Height)
	}
	// No shell, credentials, extra files, inherited stderr or network inputs.
	// IVF and FLV delimit individual frames, avoiding Annex-B parser lookahead.
	cmd := exec.CommandContext(ctx, "nice", "-n", "10", ffmpeg,
		"-nostdin", "-loglevel", "error", "-max_alloc", "16777216", "-filter_threads", "1",
		"-protocol_whitelist", "pipe", "-probesize", "32", "-analyzeduration", "1",
		"-threads", "1", "-max_pixels", "2073600", "-flags", "low_delay", "-f", "ivf", "-c:v", codec, "-i", "pipe:0",
		"-vf", filter, "-threads", "1", "-pix_fmt", "yuv420p", "-c:v", "libx264", "-profile:v", "baseline",
		"-preset", "ultrafast", "-tune", "zerolatency", "-g", "30", "-b:v", "1000k",
		"-force_key_frames", "source", "-forced-idr", "1",
		"-x264-params", "repeat-headers=1", "-flush_packets", "1", "-f", "flv", "pipe:1")
	cmd.Env = []string{}
	cmd.Dir = "/"
	if e.in, err = cmd.StdinPipe(); err != nil {
		return err
	}
	if e.out, err = cmd.StdoutPipe(); err != nil {
		_ = e.in.Close()
		return err
	}
	if err = cmd.Start(); err != nil {
		return err
	}
	e.cmd, e.size, e.running, e.index = cmd, size, e.turn, 0
	if e.h264 {
		pictures, quit := make(chan encoded), make(chan struct{})
		e.pictures, e.quit = pictures, quit
		go deliver(e.out, pictures, quit)
	}
	return nil
}

func deliver(r io.Reader, pictures chan<- encoded, quit <-chan struct{}) {
	defer close(pictures)
	if readHeader(r) != nil {
		return
	}
	for {
		au, ms, err := readAVCAt(r)
		if err != nil {
			return
		}
		select {
		case pictures <- encoded{au, pictureIndex(ms)}:
		case <-quit:
			return
		}
	}
}

func readHeader(r io.Reader) error {
	var header [13]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	if string(header[:3]) != "FLV" {
		return errFrame
	}
	return nil
}

// Encode starts a new H.264 sequence on every resolution change. An IVF
// header is generated locally, never copied from the remote stream.
// For WhatsApp pictures it returns nil: they arrive on e.pictures.
func (e *Encoder) Encode(ctx context.Context, data []byte, opt callmedia.VideoOptions) ([]byte, error) {
	if len(data) < 3 || len(data) > callmedia.MaxVideoBytes || !e.h264 && data[0]&0x10 == 0 {
		return nil, errFrame
	}
	if e.h264 {
		sps, pps := e.params.sps, e.params.pps
		f := e.params.Frame(data, 0, 0)
		if len(f.Data) == 0 {
			return nil, errFrame
		}
		data = f.Data
		if f.Key && (e.cmd == nil || e.turn != e.running || !bytes.Equal(sps, e.params.sps) || !bytes.Equal(pps, e.params.pps)) {
			// The decoder takes the real size from the parameter sets.
			if err := e.start(ctx, dimensions{16, 16}, opt); err != nil {
				return nil, err
			}
		}
	} else if data[0]&1 == 0 {
		size, err := vp8Size(data)
		if err != nil {
			return nil, err
		}
		if e.cmd == nil || size != e.size {
			if err = e.start(ctx, size, opt); err != nil {
				return nil, err
			}
		}
	}
	if e.cmd == nil {
		return nil, errFrame
	}
	process := e.cmd.Process
	limit := frameTimeout
	if e.index == 0 {
		limit = startTimeout
	}
	timeout := time.AfterFunc(limit, func() { _ = process.Kill() })
	defer timeout.Stop()
	if e.index == 0 {
		var header [32]byte
		copy(header[:], "DKIF\x00\x00\x20\x00VP80")
		if e.h264 {
			copy(header[8:], "H264")
		}
		binary.LittleEndian.PutUint16(header[12:], uint16(e.size.w))
		binary.LittleEndian.PutUint16(header[14:], uint16(e.size.h))
		binary.LittleEndian.PutUint32(header[16:], ivfRate)
		binary.LittleEndian.PutUint32(header[20:], 1)
		if _, err := e.in.Write(header[:]); err != nil {
			return nil, err
		}
	}
	var packet [12]byte
	binary.LittleEndian.PutUint32(packet[:], uint32(len(data)))
	binary.LittleEndian.PutUint64(packet[4:], e.index)
	if _, err := e.in.Write(packet[:]); err != nil {
		return nil, err
	}
	if _, err := e.in.Write(data); err != nil {
		return nil, err
	}
	e.index++
	if e.h264 {
		return nil, nil
	}
	if e.index == 1 {
		if err := readHeader(e.out); err != nil {
			return nil, err
		}
	}
	return readAVC(e.out)
}

// FFmpeg FLV tags carry exactly one AVC access unit with 4-byte lengths.
// Ignore the container metadata and sequence header. repeat-headers=1
// supplies in-band SPS/PPS on every IDR.
func readAVC(r io.Reader) ([]byte, error) {
	au, _, err := readAVCAt(r)
	return au, err
}

// readAVCAt is readAVC that also returns the presentation time in ms.
func readAVCAt(r io.Reader) ([]byte, uint32, error) {
	for range 4 {
		var tag [11]byte
		if _, err := io.ReadFull(r, tag[:]); err != nil {
			return nil, 0, err
		}
		n := int(binary.BigEndian.Uint32(tag[:]) & 0xffffff)
		if n < 5 || n > callmedia.MaxVideoBytes {
			return nil, 0, errFrame
		}
		payload := make([]byte, n+4)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, 0, err
		}
		if tag[0] != 9 || payload[1] != 1 {
			continue
		}
		if payload[0]&15 != 7 {
			return nil, 0, errFrame
		}
		// Baseline has no reordering, but add the composition time anyway.
		cto := int32(uint32(payload[2])<<16|uint32(payload[3])<<8|uint32(payload[4])) << 8 >> 8
		ms := uint32(tag[4])<<16 | uint32(tag[5])<<8 | uint32(tag[6]) | uint32(tag[7])<<24
		ms = uint32(max(0, int64(ms)+int64(cto)))
		au := payload[5:n]
		for rest := au; len(rest) > 0; {
			if len(rest) < 4 {
				return nil, 0, errFrame
			}
			size := binary.BigEndian.Uint32(rest)
			if size == 0 || size > uint32(len(rest)-4) {
				return nil, 0, errFrame
			}
			binary.BigEndian.PutUint32(rest, 1)
			rest = rest[4+size:]
		}
		return au, ms, nil
	}
	return nil, 0, errFrame
}
