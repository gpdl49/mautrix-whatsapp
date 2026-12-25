# 1:1 camera transport

Enable only for opted-in calls. The bridge handles encoded frames. H.264
travels as Annex-B access units in both directions. An Element VP8 camera
and a rotated WhatsApp camera require pixel decoding, in an FFmpeg subprocess. The bridge ignores
other camera codecs and screen shares. It never synthesizes camera input.

## Codec decision, December 2026

- [Element Web](https://github.com/element-hq/element-web/blob/adb3e4f/apps/web/src/models/Call.ts)
  uses Element Call. Its [camera preference](https://github.com/element-hq/element-call/blob/655275e/src/settings/settings.ts)
  defaults to VP8. [Publishing](https://github.com/element-hq/element-call/blob/655275e/sdk/src/media-backend/livekit/livekitOptions.ts)
  also enables simulcast. A client can select H.264.
- Element X [iOS](https://github.com/element-hq/element-x-ios/blob/44dc442/project.yml)
  and [Android](https://github.com/element-hq/element-x-android/blob/f5c4cf9/gradle/libs.versions.toml)
  include embedded Element Call and native stacks. The native
  [Rust core](https://github.com/element-hq/matrix-rust-rtc/blob/8f3206c/crates/matrix-rtc-livekit/src/video_encoding.rs)
  maps Auto to VP8 and can select H.264 where available.
- [LiveKit](https://github.com/livekit/livekit/blob/4c54bdb/pkg/config/config.go)
  enables H.264 and VP8 by default. Its [room manager](https://github.com/livekit/livekit/blob/4c54bdb/pkg/service/roommanager.go)
  uses room codecs for publication and subscription. The SFU forwards
  encoded video. Playback depends on the recipient's WebRTC decoder,
  supported H.264 profile and device. A VP8 publisher can receive H.264.

No per-room codec override was found in the Matrix ringing flow. A client
preference changes unrelated calls too. H.264-only forwarding would
typically leave the WhatsApp user without the Matrix picture. Keep the
optional VP8 converter for stock clients. The local Element Web 1.12.38 test with headless
Chromium confirmed VP8 publication and H.264 decoding on incoming and
outgoing calls. Element X was checked from source only.

On a VP8 keyframe with new dimensions the worker replaces FFmpeg and
writes a fresh IVF header. x264 emits baseline H.264 with in-band SPS/PPS
on every IDR. The FLV output supplies frame boundaries without waiting for
the next picture. H.264 passthrough preserves the sender's resolution and
profile.

## Rotation

Phones send the picture as the sensor sees it, plus a rotation in each RTP
packet. The usual way to pass that on is the `urn:3gpp:video-orientation` RTP
extension, but neither the LiveKit Go SDK v2.20.1 nor LiveKit 1.14.0
negotiates it, and browsers ignore H.264 display orientation SEI. `Upright`
therefore decodes, turns and re-encodes rotated pictures. It switches at a
keyframe and passes upright pictures through untouched. If no encoder is
available, the picture is shown sideways and retried later. The rotation in
WhatsApp's video state messages is used only until a packet carries one.

## Operational limits

Three pictures per queue, at most 1 MiB each. Gaps and overflow discard
dependent frames and request a keyframe. VP8 dimensions are bounded by
1920×1080 in either orientation. Output fits within 854×480 by default,
1280×720 optionally, preserving portrait layout. One single-threaded decoder,
filter and encoder per conversion process with nice +10. When the encoder is
behind, including while FFmpeg starts, pictures are dropped before it up to the
next input keyframe. Its output keeps a complete reference chain, so it isn't
restarted. `Upright` counts a WhatsApp picture as out of FFmpeg once it, or a
later one by its FLV timestamp, comes out, so pictures FFmpeg drops as
undecodable don't look like a stall. Input keyframes force output keyframes. A watchdog kills the process
after 3 s for the first picture and 1 s for later ones. Failures are retried
with a growing delay, and six without a healthy stretch between them stop the
outgoing camera until it's toggled. If LiveKit refuses to publish the
converted WhatsApp camera, `Upright` is stopped, releasing its encoder, and
publishing is retried on a keyframe with a delay from 1 s to 30 s. The process-wide limit defaults to four
encoders, enough for two calls. Failure or exhaustion leaves audio and
WhatsApp-to-Matrix video available.

The runtime image needs nice and FFmpeg with VP8, scale, libx264, IVF and
FLV. No new port, UDP route, token permission, device or image package was
needed in the test image. The Matrix participant must be able to publish and
subscribe to camera tracks. The tests use generated video and a fake
WhatsApp endpoint. Real device negotiation still needs verification.

## Isolation

FFmpeg gets no environment, shell, extra descriptors or inherited stderr.
Only pipe input is allowed, with a generated IVF container and explicit VP8
decoder. On Linux, before the first encoder, PR_SET_DUMPABLE=0 protects the
bridge's initial environment and memory against reads by the same UID via
procfs. A failure disables conversion. This process-wide change also
disables bridge core dumps for the rest of the process. On our Linux test
image even /proc/self/environ became inaccessible, while self status, stat,
maps, cgroup, mountinfo and executable access still worked. See
[proc_pid_environ](https://man7.org/linux/man-pages/man5/proc_pid_environ.5.html)
and [ptrace access checks](https://man7.org/linux/man-pages/man2/ptrace.2.html).

This assumes UID 1337 without capabilities, no readable secret files, a
non-secret ConfigMap at /config, no mounted service account token and
credentials supplied via environment. The input whitelist cannot contain a
compromised process. It can still use pod networking and may read sibling
processes' environments, including ordinary media conversions. Do not clear
the bridge environment after setup. dbutil opens postgres via sql.Open and
lib/pq v1.12.3 Driver.Open reparses the environment for new physical
connections, including PGPASSWORD. Stronger isolation needs a worker with
its own PID namespace and no shared credentials, plus separate network
controls. A sidecar in the same pod would still share its network.

## Local checks

Run `go test -tags goolm -race ./pkg/{callmedia,callvideo,wacall,rtccall,connector}`
and, in `third_party/meowcaller`, `go test -tags goolm -race ./...`. Install
FFmpeg with libvpx, libx264 and ffprobe to run the sample tests. Set
`VIDEO_TEST_SERVER` to the absolute path of a local LiveKit 1.14.0 binary
for `TestLocalVideoSFU` inside a disposable container. It starts a development
server on loopback port 19880, publishes synthetic H.264 and VP8 cameras,
decodes both received streams and repeats the mute/unmute cycle. Run
`TestProtectedMedia` and `TestEncoderWatchdog` in the Linux runtime image
as UID 1337 with capabilities dropped. The local Apple container runtime
did not apply the production RuntimeDefault seccomp profile.

For the full connector path, follow the [local stack setup](../rtccall/testdata/e2e/README.md).
Run `go test -race -tags goolm,rtccall_e2e -count=1 -run '^TestE2E(Video)?CallBridge$' ./pkg/connector`.
A generated H.264 camera and audio tone stand in for WhatsApp. Chromium
publishes from a canvas, reports its outgoing codec and counts decoded
frames. FFmpeg verifies the returned keyframe at the fake WhatsApp leg.

## Measurements

Run BenchmarkTwoCameras with -benchtime=1x in the Linux image. The
benchmark generates testsrc2 plus temporal uniform noise (strength 12),
encodes input VP8 at 1.5 Mbit/s, then feeds two simultaneous 180-picture
streams at 30 fps. Linux arm64 on Apple silicon, Alpine FFmpeg 8.1.4,
CPU quota 100000/100000, requested 768 MiB. Values cover FFmpeg CPU,
sum of peak RSS and per-picture pipe round trip including scaling and
encoding. Input generation, audio, Go bridge load and network are excluded.

| Input → output | Cores | MiB | Median ms | p95 ms |
|---|---:|---:|---:|---:|
| 854×480 → 480p | 0.38 | 99 | 6.5 | 8.5 |
| 1280×720 → 480p | 0.57 | 107 | 9.9 | 12.2 |
| 1280×720 → 720p | 0.64 | 115 | 11.4 | 13.6 |

Start with a **2 CPU, 1 GiB** pod limit for every two conversions and measure
on production-class amd64 hardware before raising quality or concurrency.
This is a capacity recommendation. Native amd64 was unavailable locally.
