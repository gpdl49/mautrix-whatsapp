# meowcaller source

MIT (see LICENSE). Imported from the local mcfork homestacks branch at
`75775f2f51222efc273a81bfb47385c1bc75e7e9`. This is
[purpshell/meowcaller](https://github.com/purpshell/meowcaller) at 59cb690
plus [#74](https://github.com/purpshell/meowcaller/pull/74) through 7a195e8
and the import rewrite from scripts/use-upstream-whatsmeow.sh for
go.mau.fi/whatsmeow 64f1e9c15737.

To update, merge upstream into the source fork, reapply any outstanding #74
changes and run its scripts/use-upstream-whatsmeow.sh with the bridge's
whatsmeow version. Export the following paths from that commit into an empty
directory with git archive and replace this snapshot. Keep LICENSE, go.mod,
go.sum, root Go files except source.go and sink.go (file playback/recording),
diag/recorder.go, internal, mlow (including embedded seeds), relay, rtp,
signaling, srtp, stun and util. Exclude testdata and tests except
engine_{ended_notice,own_relaylatency,relay_close}_test.go, session_test.go
and signaling/stanza_test.go. Run go mod tidy here, record the new revision,
then replay the separate local patches following the import commit. Run
go test -race ./... here and rerun the bridge checks including pkg/wacall.

Local group call patch: direct_group.go and direct_group_test.go add group calls
to the Direct path. Its hooks are the group field, the handleGroup call and
Stats.EpochsMissed in direct.go, the syncGroupReceivers call in engine_media.go,
re-allocation when the participant list changes in engine_group_relay.go, and the
optional participant state in signaling/group.go.

The root go.mod replace and Dockerfile COPY include the library in the build.

Keep direct_video.go and direct_video_test.go when replaying the local
patches. Direct video reuses meowcaller's existing control state machine,
H.264 sender, assembler and authenticated feedback. The local hooks allow
opt-in preaccept, explicit video answer and placement, feedback requests,
and outbound RTP orientation. The synthetic relay test uses FFmpeg when
installed and independently checks both video directions and continued audio.

Local robustness and performance patch (December 2026 review). New files:
direct_homestacks.go (`Direct.SetPanicLogger`, recovered media panics logged at
warn with the stack at debug, value reduced to its type unless it is a runtime
error; `Stats.RTCPIn`, authenticated peer RTCP, for the bridge's inactivity
timeout), group_roster_homestacks.go (roster cap of 128 connected devices and
1024 entries, at most 8 epochs buffered ahead of their roster, and the call
creator may only repeat roster devices and PIDs the call service already sent),
group_audio_mixer_test.go, group_roster_homestacks_test.go, media_bench_test.go
(`go test -run xxx -bench Media -benchmem .`) and mlow/digest_test.go. Hooks,
each tagged `homestacks`:

- direct.go: `panicLog` field, its Nop default in NewDirect, `RTCPIn` in
  PacketStats and the `reportMediaPanic` call in recoverMedia.
- direct_group.go: `rosterUpdateAllowed` in onGroupUpdate.
- group_media_receive.go: `checkGroupRosterSize` and `ssrcCollides` (a
  colliding device is left out instead of rejecting the whole roster) in
  prepareGroupUpdateLocked, `skippedDevices`, and `makeRoomForPendingEpoch`
  in ApplyGroupRawEpoch.
- engine_media.go: `countPeerRTCP` after SRTCP authentication; the group
  mixer goroutine starts with group mixing (`startMixer`), never in a 1:1
  call; per-packet and per-frame diag map literals and RMS passes only run
  with a recorder.
- group_audio_mixer.go: fixed per-participant buffers compacted in place, a
  reused chunk buffer and ID slice, and an in-place framer.
- mlow: encoder FCB search scratch, pitch search scratch and lag cache reuse,
  pooled FFT buffers, `cdfWindow` table subslices; the decoder reuses FFT
  buffers. `freshScratch` (tests only) restores fresh buffers so
  `TestScratchReuseIsBitExact` can compare both on any architecture, and
  `TestCodecOutputDigest` pins arm64 digests.
