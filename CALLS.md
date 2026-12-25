# Bridged WhatsApp calls (work in progress)

A homestacks fork feature. 1:1 calls between WhatsApp and Element in both directions, with optional video.
Audio in WhatsApp group calls is an add-on with its own switch, see [Group calls](#group-calls).

## Shape

```
WhatsApp ⇄ pkg/wacall ⇄ callmedia.Leg ⇄ pkg/connector/callbridge*.go ⇄ callmedia.Leg ⇄ pkg/rtccall ⇄ LiveKit SFU ⇄ Element
           (meowcaller)                  (glue, state, commands)                       (MatrixRTC)
```

| Package | Job |
|---|---|
| `pkg/callmedia` | The interfaces between the parts. Change it only by agreement; everything else builds on it. |
| `pkg/wacall` | WhatsApp side, on `third_party/meowcaller` through a `replace` in `go.mod`. |
| `pkg/rtccall` | MatrixRTC side: token from the authoriser, call membership, ring, LiveKit audio and camera tracks. |
| `pkg/callvideo` | H.264 access units, orientation and optional VP8 conversion. |
| `pkg/connector/callbridge*.go` | Call state machine, call rooms, config, `!wa` commands, WhatsApp/Matrix pairing. |

## Decisions

- **One private, unencrypted room per call, not the portal.** Portals are encrypted, so a call there
  would need per-participant media keys sent over Olm from a ghost, and ghosts have no crypto device.
  The room is invite-only, holds just the contact's ghost, the bot and the user, and is deleted after
  the call. Media is encrypted in transit. Our own SFU and this bridge can access it.
- **Off unless a login opts in.** `call_bridge.enabled` defaults to false and `!wa call-bridge on`
  enables one login. For a login that has not opted in, nothing may be hooked into its WhatsApp
  client and its calls must behave exactly as before.
- **Incoming:** ring Matrix first; answer WhatsApp only once the user has joined with working media.
  If Matrix cannot be rung, fall back to the existing call auto-reply for that login.
- **Outgoing:** `!wa call` in a DM portal rings the user on Matrix first, then places the
  WhatsApp call once they have joined.
- **Either side ending ends both.** No path may leave a WhatsApp call or a Matrix membership open,
  including a bridge restart.
- One bridged call at a time per login. Video offers are answered as audio by default.

## Connector and operations

The network configuration has a master switch and separate opt-in for each login.

```yaml
call_bridge:
    enabled: false
    video: false
    video_encoders: 4
    video_height: 480
    ring_timeout: 45s
    cleanup_retry_interval: 10m
    authoriser_url: ""
```

Setting `enabled` to true permits opt-in. It never enrolls a login. False disables
even previously opted-in logins on startup. Their preferences survive. This differs
from `call_auto_reply.enabled`, which supplies a default for every login. The optional
authoriser override takes an HTTPS URL, which is also published to clients, so Element must be
able to reach it. The two adapters are constructed in `callbridge_login.go`. An absent
adapter leaves the existing WhatsApp offer handling in place.

Use `!wa call-bridge [login ID] on|off|show` in the bot DM or a portal. The optional
login ID accepts a leading plus. Without it the portal receiver or sole login wins.
An ambiguous command lists the logins and their status. Once a login is selected,
call commands use “your login” outside the bot DM to keep its number private. On attaches immediately to
a running client or on its next connection. Off cancels the call and detaches the
adapter. In a WhatsApp DM, `!wa call` (or `!wa call-bridge call`) dials through that
DM's login only, and `!wa call video` starts with video. `!wa call link` sends an
invite link instead, as `!wa call` did before December 2026.

The call worker reserves one slot per login. Each side gets its own ring timeout,
including setup. There is no limit on connected duration. The first successful
Matrix media connection allows WhatsApp answer or dial. Each reader feeds the
other leg's bounded writer directly. Either disconnect cancels both readers.
A second 1:1 offer during a call is not declined: a decline from the bridge, a
linked device, would stop the user's phone ringing too. It does not ring in Matrix;
the caller's chat gets "Missed WhatsApp call while in another call." once per call.
A WhatsApp websocket drop does not end a call: media runs over the UDP relay and the
socket usually reconnects within a second. The call ends only if the socket stays
down for 15 s (`pkg/wacall`; the connector backs this up after 20 s), or at once on
logout or another permanent disconnect. A live 1:1 call also ends after 60 s with
nothing from the WhatsApp peer on the relay. A muted peer still sends RTCP sender
reports, so this only catches a peer that vanished without hanging up. While active, the login bypasses
the legacy 1:1 auto-decline and call-start notice. If room setup or Matrix ringing
fails, the worker rejects the offer once and uses that login's configured
auto-reply, including cooldown. A missed ring, phone answer or failure after the
user joins does not send that text. Group calls are left alone unless
[turned on](#group-calls). Call summaries
go to the DM. A random `call_id` ties together state changes and debug records for
both network IDs.

### Experimental 1:1 video

With `call_bridge.video: true`, opted-in logins can answer video calls and
use `!wa call video` in a DM. Both directions use the same temporary
room and `m.direct` setup and cleanup as audio. An audio call can gain a
camera later. An incoming upgrade accepts the peer's camera. Sending
requires a camera track from the Matrix user. Screen shares are ignored.

Upright H.264 passes through in both directions. FFmpeg converts VP8 from
Matrix, and turns WhatsApp pictures that a phone sends sideways, as phones
usually do in portrait. A call can therefore use two encoders.
`video_height` caps converted output at 480p or 720p. `video_encoders` limits
concurrent conversions across all logins. Exhaustion or converter failure
leaves audio and incoming video active, though possibly sideways. If LiveKit
refuses to publish the WhatsApp camera, its converter stops, releasing the encoder,
and publishing is retried on a keyframe after 1 s, doubling to 30 s, for as long as
that SFU connection lasts. On Linux the first conversion attempt
disables bridge core dumps for the process lifetime. Review the
[codec decision, measurements and process isolation limits](pkg/callvideo/README.md)
before enabling video.

### Call room requirements

The bot creates a non-federated private room and invites the local ghost and
the local user. The ghost joins as an appservice user and the user joins through
double puppeting. The bot retains invite and moderation privileges. The power
level override omits `users`, preserving the default creator grant on older
rooms and respecting the v12 ban on explicit creator entries. Both RTC membership
event types are writable at level zero.

The room is listed in the user's `m.direct` for as long as the call lasts. Without
that, Element announces a "Group call" instead of an incoming voice call. It needs
`matrix.sync_direct_chat_list`, and a failure there never stops a call.

In mautrix-go v0.34.0, `ASIntent.CreateRoom` injects encryption when
`encryption.default` is true. These rooms use the underlying bot client and leave
portal encryption untouched. Synapse can independently force encryption for
private rooms via [its encryption default](https://element-hq.github.io/synapse/latest/usage/configuration/config_documentation.html#encryption_enabled_by_default_for_room_type).
The connector checks actual state before ringing and fails closed on encryption,
unexpected members, missing joins or a non-invite join rule. Encrypted rooms
produce an error log and follow the incoming fallback path.

### Call links

The [auto-reply and invite links](HOMESTACKS.md#call-links) use public, federating,
unencrypted rooms. Redials during cooldown reuse a link only with at least ten
minutes remaining. At expiry the bot checks both RTC membership event types
and extends the deadline ten minutes while a call is live. It retries failed
cleanup on the same interval as private room cleanup. Auto-reply notices report
decline and text outcomes separately. Bridge fallback leaves the decline outcome
unspecified because the call worker handles it separately.

### SFU reconnection

The LiveKit SDK resumes a dropped SFU connection on its own for 10 s. After that,
or when the SDK starts a fresh session, the bridge closes the connection and joins
again with a new token, for up to 45 s. A join that the closed connection's SDK
already had in flight can still land up to its 10 s connect timeout later, and the
SFU then removes the new connection as a duplicate identity. Within 15 s of a
replacement the bridge treats that as a lost connection and joins again, at most
twice a call. Any other removal by the SFU ends the call as `sfu_removed`.

### Recovery

The fork owns `homestacks_call_bridge_version` and three tables. The login opt-in
in `homestacks_call_bridge_login` is revoked when the upstream login is deleted.
`homestacks_call_bridge_wa` stores opaque recovery data as soon as an offer or
outgoing handle is available. A connected adapter calls `EndStale` for rows from
before attachment. Failed attempts are retried on reconnect, and every 30 s while
connected. A terminate that fails when a call ends is retried the same way. Rows older than four
hours or belonging to disabled logins are discarded. No adapter is attached to
recover a disabled login.

`homestacks_call_bridge_room` records the room immediately after creation, before
invitations. Every exit attempts removal, and startup sweeps previously recorded
rooms even with calling disabled. The bot redacts residual RTC state, removes
members and pending invites, then leaves last. This empties the room without a
Synapse admin token. Server history retention still applies. Failed cleanup retries
every `cleanup_retry_interval` and at restart. A crash or lost response between
server-side room creation and recording the returned ID can still strand a room.

## Testing

`TestE2ECallBridge` in `pkg/connector` runs calls both ways through the real connector,
room handling and MatrixRTC code to Element Web, with a made-up WhatsApp leg. It uses the
same local stack, variables and build tag as the tests in `pkg/rtccall/testdata/e2e`.
`TestE2EGroupCall` does the same for group calls, with one tone for the mixed audio.

## Group calls

Off by default. A group call is bridged only if `call_bridge.group_calls.enabled` is
true, the login has opted in to the call bridge, and that login has either turned on
ringing for the group or asked for the call.

```yaml
call_bridge:
    group_calls:
        enabled: false
        confirm_above: 5
```

In the group's portal:

| Command | Effect |
|---|---|
| `!wa group-call ring on` / `ring off` | Whether incoming calls in this group ring in Matrix, for one login. Off by default. |
| `!wa group-call show` | The setting, and who is connected during a call. Contact names only. |
| `!wa group-call` | Ring yourself in Matrix, then everyone in the group once you have joined. |
| `!wa group-call <number>` | The same for more people than `confirm_above` (0 means always). The number must match the group's current size. |

`start`, as in `!wa group-call start`, still works. `!wa call` in a group points here.

A login ID can come first, as in `!wa group-call 15550000001 show`. Only the login's
owner can use it. A call needs 2 to 31 other people, fixed when the command is given.

### How it looks in Matrix

One participant, the bridge bot, carries everyone's audio mixed together. The room is
"WhatsApp group call: <group>" and holds only the bot and the login's owner, even if
others in the portal use the bridge. One ghost per person would show who is speaking,
but needs a LiveKit connection and call membership for each, and changes to them as
people come and go. `callmedia.GroupLeg.Participants` already gives stable IDs, and
the engine decodes each person separately, so a later optional interface can add it.

Unlike a 1:1 call room, this one is not added to the user's direct chats, so Element
announces it as a group call.

Notices go to the owner's management room, because the portal can have other readers.

### Not answering

Not answering sends nothing to WhatsApp, so the call goes on for the others and your
phone keeps ringing. The same holds if the login is busy, room setup fails or the bridge
restarts while ringing. No auto-reply is sent. The auto-reply's
`include_group_calls` declines calls, so it skips groups that ring in Matrix.

The recovery record is empty of actions while a call rings. It is replaced just before
joining, so a restart leaves a call the bridge had joined. If that write fails the bridge
does not join.

### Coexistence and limits

- One call per login, 1:1 or group. A second group offer is ignored, not declined.
- The bridge leaves a joined call after 60 seconds with nobody else in it.
- WhatsApp sometimes only announces a group call to linked devices. That can't be
  answered. In a group with ringing on, the owner gets a notice instead.
- Calls with several people but no group never ring. A 1:1 call that someone turns into a
  group call is not followed.
- Joining a call that rang here works while it is still going. There is no command to join
  one that never rang here.
- Call links and waiting rooms are out.
- Audio only. A video call is joined without sending video.

The opt-ins are in `homestacks_call_group`, versioned in `homestacks_call_group_version`,
and are deleted with the login. Both tables are created only once the switch is on.

### What video would need

The call must be accepted with `<video>`, which already happens for video offers, and
video subscriptions must follow the roster as audio ones do. The engine has per-person
frames in `OnParticipantVideoFrame`. The choice is one track per person, or one track
that follows the speaker as upstream's 91eff85 does. The 1:1 video work covers the codec,
keyframe requests and LiveKit track, but its interface needs a participant ID.

### Unproven against WhatsApp

The WhatsApp side is tested only with a simulated service and relay. A live test should establish:

- whether these logins get real offers or only announcements;
- whether WhatsApp accepts our typed acknowledgement followed by whatsmeow's generic one;
- whether the creator hanging up ends the call for the others;
- key changes and relay moves with real phones.

The incoming routing and group dialling started from ideas in upstream's unmerged
`rajeh/calls` branch (8521def, 9b5c322). The wire behaviour follows the notes in
[whatsapp-rust #1602](https://github.com/oxidezap/whatsapp-rust/pull/1602).
