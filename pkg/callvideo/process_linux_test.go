package callvideo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/util/ffmpeg"
	"go.mau.fi/util/lottie"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
)

func TestEncoderChild(t *testing.T) {
	if !strings.HasSuffix(os.Args[0], "/proc-check") {
		t.Skip("subprocess only")
	}
	for _, file := range []string{"environ", "mem"} {
		f, err := os.Open(fmt.Sprintf("/proc/%d/%s", os.Getppid(), file))
		if err == nil {
			_ = f.Close()
		}
		if !errors.Is(err, os.ErrPermission) {
			t.Fatalf("%s: expected permission denied, got %v", file, err)
		}
	}
}

func TestProtectedMedia(t *testing.T) {
	if os.Getuid() == 0 || !lottie.Supported() {
		t.Skip("run as bridge UID in the runtime image")
	}
	frames := sample(t, "160x120")
	var first, second Encoder
	defer first.Close()
	defer second.Close()
	opts := callmedia.VideoOptions{MaxEncoders: 2, Height: 480}
	au, err := first.Encode(t.Context(), frames[0], opts)
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command("/proc/self/exe", "-test.run=^TestEncoderChild$")
	child.Args[0] = "/proc-check"
	child.Env = []string{}
	if out, err := child.CombinedOutput(); err != nil {
		t.Fatalf("child: %v %s", err, out)
	}
	for _, file := range []string{"status", "maps", "cgroup", "mountinfo", "stat"} {
		f, err := os.Open("/proc/self/" + file)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	if _, err = second.Encode(t.Context(), frames[0], opts); err != nil {
		t.Fatal(err)
	}
	image, err := ffmpeg.ConvertBytes(t.Context(), au, ".jpg", []string{"-f", "h264"}, []string{"-frames:v", "1", "-update", "1", "-f", "image2"}, "video/h264")
	if err != nil || !bytes.HasPrefix(image, []byte{255, 216}) {
		t.Fatalf("ffmpeg: %v", err)
	}
	var png bytes.Buffer
	err = lottie.Convert(t.Context(), strings.NewReader(`{"v":"5.7.4","fr":30,"ip":0,"op":30,"w":64,"h":64,"layers":[{"ty":1,"ind":1,"sw":64,"sh":64,"sc":"#00ff00","ip":0,"op":30,"ks":{"o":{"k":100},"p":{"k":[0,0,0]},"a":{"k":[0,0,0]},"s":{"k":[100,100,100]},"r":{"k":0}}}]}`), "", &png, "png", 64, 64)
	if err != nil || !bytes.HasPrefix(png.Bytes(), []byte("\x89PNG")) {
		t.Fatalf("lottie: %v", err)
	}
}

// BenchmarkTwoCameras runs paced streams. Use -benchtime=1x in the bridge
// image. Generation is outside the measured interval. Report the children
// only, excluding the Go bridge, SFU, transport and audio.
func BenchmarkTwoCameras(b *testing.B) {
	for _, mode := range []struct {
		size   string
		height int
	}{{"854x480", 480}, {"1280x720", 480}, {"1280x720", 720}} {
		b.Run(fmt.Sprintf("%s_to_%d", mode.size, mode.height), func(b *testing.B) {
			raw, err := exec.Command("ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size="+mode.size+":rate=30,noise=alls=12:allf=t+u:all_seed=17", "-frames:v", "180", "-c:v", "libvpx", "-deadline", "realtime", "-cpu-used", "8", "-b:v", "1500k", "-g", "30", "-f", "ivf", "-").Output()
			if err != nil {
				b.Fatal(err)
			}
			var frames [][]byte
			for raw = raw[32:]; len(raw) > 0; {
				n := binary.LittleEndian.Uint32(raw)
				frames = append(frames, raw[12:12+n])
				raw = raw[12+n:]
			}
			b.ResetTimer()
			for range b.N {
				var wg sync.WaitGroup
				var latency [2][180]time.Duration
				var cpu [2]time.Duration
				var rss [2]int64
				start := time.Now()
				for i := range 2 {
					wg.Go(func() {
						var e Encoder
						defer e.Close()
						for j, f := range frames {
							time.Sleep(time.Until(start.Add(time.Duration(j) * time.Second / 30)))
							now := time.Now()
							if _, err := e.Encode(b.Context(), f, callmedia.VideoOptions{MaxEncoders: 2, Height: mode.height}); err != nil {
								b.Error(err)
								return
							}
							latency[i][j] = time.Since(now)
						}
						cmd := e.cmd
						e.Close()
						cpu[i] = cmd.ProcessState.UserTime() + cmd.ProcessState.SystemTime()
						rss[i] = cmd.ProcessState.SysUsage().(*syscall.Rusage).Maxrss
					})
				}
				wg.Wait()
				wall := time.Since(start)
				times := append(latency[0][:], latency[1][:]...)
				slices.Sort(times)
				b.ReportMetric(float64(cpu[0]+cpu[1])/float64(wall), "cores")
				b.ReportMetric(float64(rss[0]+rss[1])/1024, "MiB")
				b.ReportMetric(float64(times[len(times)/2])/1e6, "p50-ms")
				b.ReportMetric(float64(times[len(times)*95/100])/1e6, "p95-ms")
			}
		})
	}
}

// Run this test binary in place of FFmpeg for the watchdog case. Only
// hang if the child has the expected empty environment and low priority.
func TestMain(m *testing.M) {
	if strings.HasSuffix(os.Args[0], "/ffmpeg") {
		priority, err := syscall.Getpriority(syscall.PRIO_PROCESS, 0)
		// Linux getpriority returns 20 minus the nice value.
		if err != nil || priority > 10 || len(os.Environ()) != 0 {
			os.Exit(1)
		}
		time.Sleep(5 * time.Second)
		os.Exit(2)
	}
	os.Exit(m.Run())
}

func TestEncoderWatchdog(t *testing.T) {
	dir := t.TempDir()
	// nice execs the encoder, so /proc/self would be nice itself.
	real, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(real, dir+"/ffmpeg"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("BRIDGE_TEST_SENTINEL", "test")
	var e Encoder
	defer e.Close()
	before := time.Now()
	_, err = e.Encode(t.Context(), []byte{0x10, 0, 0, 0x9d, 1, 0x2a, 160, 0, 120, 0}, callmedia.VideoOptions{MaxEncoders: 2, Height: 480})
	if e.cmd == nil {
		t.Fatal(err)
	}
	cmd := e.cmd
	e.Close()
	if err == nil || time.Since(before) > startTimeout+time.Second || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("expected watchdog kill of isolated child, got %v, %v", err, cmd.ProcessState)
	}
}

func TestProtectionFailure(t *testing.T) {
	original := protectParent
	defer func() { protectParent = original }()
	protectParent = func() error { return syscall.EPERM }
	var e Encoder
	defer e.Close()
	_, err := e.Encode(t.Context(), []byte{0x10, 0, 0, 0x9d, 1, 0x2a, 160, 0, 120, 0}, callmedia.VideoOptions{MaxEncoders: 2, Height: 480})
	if !errors.Is(err, errProtection) || e.cmd != nil {
		t.Fatal("unprotected encoder allowed")
	}
}
