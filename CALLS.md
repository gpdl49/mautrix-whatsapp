# Bridged WhatsApp calls (work in progress)

A homestacks fork feature. 1:1 calls between WhatsApp and Element in both directions, with optional video.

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
- **Outgoing:** `!wa call-bridge call` in a DM portal rings the user on Matrix first, then places the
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
    video_encoders: 2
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
An ambiguous command lists the logins and their status. On attaches immediately to
a running client or on its next connection. Off cancels the call and detaches the
adapter. In a WhatsApp DM, `!wa call-bridge call` dials through that DM's login only.
The older `!wa call` still sends an invite link.

The call worker reserves one slot per login. Each side gets its own ring timeout,
including setup. There is no limit on connected duration. The first successful
Matrix media connection allows WhatsApp answer or dial. Each reader feeds the
other leg's bounded writer directly. Either disconnect cancels both readers.
A second incoming offer is declined as busy. While active, the login bypasses
the legacy 1:1 auto-decline and call-start notice. If room setup or Matrix ringing
fails, the worker rejects the offer once and uses that login's configured
auto-reply, including cooldown. A missed ring, phone answer or failure after the
user joins does not send that text. Group handling is unchanged. Call summaries
go to the DM. A random `call_id` ties together state changes and debug records for
both network IDs.

### Experimental 1:1 video

With `call_bridge.video: true`, opted-in logins can answer video calls and
use `!wa call-bridge video` in a DM. Both directions use the same temporary
room and `m.direct` setup and cleanup as audio. An audio call can gain a
camera later. An incoming upgrade accepts the peer's camera. Sending
requires a camera track from the Matrix user. Screen shares are ignored.

H.264 passes through in both directions. Only VP8 from Matrix needs FFmpeg.
`video_height` caps converted output at 480p or 720p. `video_encoders` limits
concurrent conversions across all logins. Exhaustion or converter failure
leaves audio and incoming video active. On Linux the first conversion attempt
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

### Recovery

The fork owns `homestacks_call_bridge_version` and three tables. The login opt-in
in `homestacks_call_bridge_login` is revoked when the upstream login is deleted.
`homestacks_call_bridge_wa` stores opaque recovery data as soon as an offer or
outgoing handle is available. A connected adapter calls `EndStale` for rows from
before attachment. Failed attempts are retried on reconnect. Rows older than four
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
