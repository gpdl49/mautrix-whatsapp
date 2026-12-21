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
	cmd      *exec.Cmd
	in       io.WriteCloser
	out      io.ReadCloser
	size     dimensions
	index    uint64
	reserved bool
}

func (e *Encoder) stop() {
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
	// No shell, credentials, extra files, inherited stderr or network inputs.
	// IVF and FLV delimit individual frames, avoiding Annex-B parser lookahead.
	cmd := exec.CommandContext(ctx, "nice", "-n", "10", ffmpeg,
		"-nostdin", "-loglevel", "error", "-max_alloc", "16777216", "-filter_threads", "1",
		"-protocol_whitelist", "pipe", "-probesize", "32", "-analyzeduration", "1",
		"-threads", "1", "-max_pixels", "2073600", "-f", "ivf", "-c:v", "vp8", "-i", "pipe:0",
		"-vf", size.scale(opt.Height), "-threads", "1", "-c:v", "libx264", "-profile:v", "baseline",
		"-preset", "ultrafast", "-tune", "zerolatency", "-g", "30", "-b:v", "1000k",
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
	e.cmd, e.size, e.index = cmd, size, 0
	return nil
}

// Encode starts a new H.264 sequence on every resolution change. An IVF
// header is generated locally, never copied from the remote stream.
func (e *Encoder) Encode(ctx context.Context, data []byte, opt callmedia.VideoOptions) ([]byte, error) {
	if len(data) < 3 || len(data) > callmedia.MaxVideoBytes || data[0]&0x10 == 0 {
		return nil, errFrame
	}
	if data[0]&1 == 0 {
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
	timeout := time.AfterFunc(500*time.Millisecond, func() { _ = process.Kill() })
	defer timeout.Stop()
	if e.index == 0 {
		var header [32]byte
		copy(header[:], "DKIF\x00\x00\x20\x00VP80")
		binary.LittleEndian.PutUint16(header[12:], uint16(e.size.w))
		binary.LittleEndian.PutUint16(header[14:], uint16(e.size.h))
		binary.LittleEndian.PutUint32(header[16:], 30)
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
	if e.index == 0 {
		var header [13]byte
		if _, err := io.ReadFull(e.out, header[:]); err != nil {
			return nil, err
		}
		if string(header[:3]) != "FLV" {
			return nil, errFrame
		}
	}
	e.index++
	return readAVC(e.out)
}

// FFmpeg FLV tags carry exactly one AVC access unit with 4-byte lengths.
// Ignore the container metadata and sequence header. repeat-headers=1
// supplies in-band SPS/PPS on every IDR.
func readAVC(r io.Reader) ([]byte, error) {
	for range 4 {
		var tag [11]byte
		if _, err := io.ReadFull(r, tag[:]); err != nil {
			return nil, err
		}
		n := int(binary.BigEndian.Uint32(tag[:]) & 0xffffff)
		if n < 5 || n > callmedia.MaxVideoBytes {
			return nil, errFrame
		}
		payload := make([]byte, n+4)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
		if tag[0] != 9 || payload[1] != 1 {
			continue
		}
		if payload[0]&15 != 7 {
			return nil, errFrame
		}
		au := payload[5:n]
		for rest := au; len(rest) > 0; {
			if len(rest) < 4 {
				return nil, errFrame
			}
			size := binary.BigEndian.Uint32(rest)
			if size == 0 || size > uint32(len(rest)-4) {
				return nil, errFrame
			}
			binary.BigEndian.PutUint32(rest, 1)
			rest = rest[4+size:]
		}
		return au, nil
	}
	return nil, errFrame
}
