# WhatsApp audio leg

Create one `wacall.New(wa, log)` for each opted-in login and immediately set
`OnIncoming`. Run construction outside a whatsmeow callback. It can run on
a connected client and takes effect for subsequent offers. Keep the callback
short. Start Matrix work in another goroutine. The connector must suppress
its usual auto-decline on bridged calls since its original CallOffer and
CallOfferNotice handlers still run. PeerJID returns the non-device creator
JID (often a LID). Place takes a user JID, including LIDs.

Call Close on opt-out, client replacement and bridge shutdown. Close works
inside event handlers. It synchronously disables the instance, ends its call
and removes the event listener asynchronously because dispatch holds a read
lock. A login without an instance has no listener or client modifications.

The normal meowcaller NewClient uses reflection and unsafe to change
whatsmeow's private nodeHandlers map before Connect. This integration uses
the local NewDirect entry point per call. It gets typed events through one
AddEventHandler per login. At whatsmeow 64f1e9c, receiveResponse routes
acknowledgements by stanza ID before dispatch. Register WaitResponse before
each relevant send and retire it on reply, timeout or teardown. Recheck the
cancellation semantics in signaling.go on upgrades. We use the typed event
timestamp for the 30-second stale offer cutoff because the outer queue
duration is unavailable. Ended notices are handled first.

Save RecoveryData promptly, scoped to that login. It contains call ID and
routing JIDs (personal data), including outbound target devices, with no keys
or tokens. After a crash call EndStale on a connected login. It sends a
terminate with a fresh stanza ID, waits up to 10 seconds and logs the ack
status. A disconnect ends both media and ringing locally. The same instance
attempts one stale terminate on reconnect. A new instance needs the saved
data. An ack confirms server response only. Whether WhatsApp honours a
terminate across sessions needs a live check.

## Group calls

The same instance implements `callmedia.GroupCalls`. Without `OnGroup` it ignores
group calls. With it, `Wanted` decides per group, synchronously and before anything
is acknowledged, so an unwanted group is untouched.

An offer calls `Ring`. An announcement without an offer calls `Unanswerable` after
5 seconds. `Reject`, a timeout, `Close` or a disconnect before joining sends nothing
to WhatsApp, since a reject would be an explicit decline. Until then `RecoveryData`
only marks a ringing call, and `EndStale` does nothing with it. Store
`JoinRecoveryData` before `Answer`, so that a restart leaves the call.

`PlaceGroup` rings the given members, without the login's own account, and needs two
to 31 who can be reached. WhatsApp may refuse some of them and still start the call. If the
group already has a call, `WaitAnswered` returns `ErrGroupHasCall`.

A joined call ends with reason `alone` after 60 seconds with nobody else connected.
Info logs carry only a `group` flag and `epochs_missed`, the key changes we could not
read. A rising `decode_failures` with `epochs_missed` above 0 means someone's audio
can't be decrypted.

## Media and observability

Allow outbound IPv4 UDP to the endpoints and ports advertised in WhatsApp
relay offers (often 3478) and return traffic. Each call uses an ephemeral
socket. There is no listener to expose, extra permission, device, native
codec or image package. The normal whatsmeow connection carries signalling.
The adapter doesn't use an HTTP proxy for UDP.

A call times out after 60 seconds of ringing. After the accept, the first
decoded audio makes it live. If the peer sends none (they may be muted), it
goes live after 6 seconds provided the relay has answered; otherwise it ends
18 seconds after the accept with media_timeout. Setup contexts can
be cancelled after success. PCM queues hold up to 120 ms per direction
in addition to meowcaller's own playout buffer. Gaps play as silence.

At info level, compare the two directions by call_ref (short digest of call
ID). first_audio_ms is measured from setup to first decoded RTP, or -1 if
absent. frames_in/out count 20 ms equivalents delivered to the adapter,
including samples later dropped. audio_packets_out counts successful RTP
sends including silence. allocated means the allocate was sent. Compare
relay_packets_in, rtp_packets_in, decode_failures, audio_packets_in and
audible_chunks_in (PCM exceeding 0.001) to separate relay silence, non-RTP
traffic, rejected packets and decoded silence. Keep raw diagnostics off.

## Inbound audio review

- [#22](https://github.com/purpshell/meowcaller/issues/22) and
  [#36](https://github.com/purpshell/meowcaller/issues/36) describe a short
  initial burst then silence. [#24](https://github.com/purpshell/meowcaller/issues/24)
  reports no sink writes. [#37](https://github.com/purpshell/meowcaller/issues/37)
  saw no inbound RTP. These predate [#74](https://github.com/purpshell/meowcaller/pull/74),
  which reports only the relay actually joined. The sink attaches before
  signalling. [#26](https://github.com/purpshell/meowcaller/pull/26) broadcasts
  on multiple relays and merges duplicate streams. No evidence yet of
  migration despite the corrected single-relay report. Leave fanout out
  pending a reproduction.
- [#40](https://github.com/purpshell/meowcaller/issues/40) shows offers
  without is_fna. #74 still selected the callee's outbound endpoint there.
  Adapted [#42](https://github.com/purpshell/meowcaller/pull/42) to prefer the
  measured caller relay with the lowest RTT and a usable token. Both the
  report and allocation use the same selector. This is a heuristic.
- [#49](https://github.com/purpshell/meowcaller/pull/49) also identifies
  missing outbound reports. Start the exchange on preaccept or a probe,
  reporting the actual outbound relay once as in #74. Two bridge logins
  would otherwise both wait for a probe. Omit the artificial latency values.
  The old deferred-accept fix is obsolete because Answer sends immediately.

See [the import notes](../../third_party/meowcaller/README.homestacks.md).
Run tests in both Go modules. The in-memory media pair test uses the real
MLow and RTP paths with a simulated relay. It cannot verify WhatsApp server
routing, negotiation with phones or the deployed network.

## Optional cameras

Only the connector's opted-in 1:1 adapter calls EnableVideo. Direct advertises
the decoder on video preaccept. AnswerVideo accepts remote video, PlaceVideo
advertises H.264 and RunVideo starts after both audio legs connect. The
existing Answer and Place methods keep their audio semantics. A peer upgrade
authorizes reception. An outbound upgrade waits for peer acceptance. Muting
clears the short picture queue. WhatsApp video state travels through ordinary
UnknownCallEvent dispatch, checked against the call and device, without raw
handler replacement. Authenticated video RTP carries clockwise quarter turns.
PLIs toward WhatsApp use the next authenticated packet's SSRC and the existing
loss-recovery rate limit. Real device negotiation still needs verification.
