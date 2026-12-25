# homestacks fork of mautrix-whatsapp

This is [gpdl49/mautrix-whatsapp](https://github.com/gpdl49/mautrix-whatsapp), a fork of
[mautrix/whatsapp](https://github.com/mautrix/whatsapp) used by the
[homestacks](https://github.com/vidurb/homestacks) GitOps repo. Read this file first when an
upstream merge conflicts.

## What the fork adds

**Bridged voice calls.** See [CALLS.md](CALLS.md) for the media adapters and
connector. `call_bridge.enabled` defaults to false. True only permits opt-in via
`!wa call-bridge [login ID] on`. False disables even opted-in logins. Use
`off` or `show` to disable or inspect one login, and `!wa call` in
a WhatsApp DM to ring Matrix before dialing. Each login gets its own call slot.
Calls use temporary, non-federated, unencrypted private rooms and require double
puppeting. `ring_timeout` defaults to 45s per side and `cleanup_retry_interval`
to 10m for failed room removals. Live calls have no duration limit. A WhatsApp
websocket drop shorter than 15 s keeps the call, and a second caller gets a missed-call
notice instead of a decline; see [CALLS.md](CALLS.md). The optional
`authoriser_url` overrides MatrixRTC discovery.
Experimental 1:1 video also requires `call_bridge.video: true` (default false).
Use `!wa call video` in a DM to start with video. Review the
[conversion and isolation limits](pkg/callvideo/README.md) before enabling it.

**Group calls.** An add-on to the above, off unless `call_bridge.group_calls.enabled` is
true. `!wa group-call ring on` makes one group's calls ring for one login, and
`!wa group-call` calls everyone in it. See [Group calls](CALLS.md#group-calls).

**Call auto-reply.** With `call_auto_reply.enabled: true` the bridge defaults to
replying on all logins. An active voice bridge only uses this for 1:1 calls if
Matrix cannot be rung. For a normal incoming 1:1 auto-reply the bridge:

1. tries to decline the call (`whatsmeow.Client.RejectCall`) and reports a failed decline in the notice,
2. texts the caller a configurable message, rendered from a Go template with `{{.Name}}`, `{{.Phone}}`,
   `{{.CallType}}`, `{{.Account}}` (the user's own number that was called) and `{{.CallLink}}` — an Element Call link to a Matrix room created for this
   call (see **Call links** below);
3. posts a notice, as the user, into the Matrix portal with the same link, so the user is effectively
   "rung" on Matrix and can click straight into the call.

Overlapping calls from the same caller on one login wait for the previous send to finish.
A caller only gets one text per `cooldown` (default 10m) no matter how often they retry; calls are still
declined and still produce a Matrix notice. Group calls are ignored unless `include_group_calls` is set.
The cooldown only starts once a text has actually been sent: a failed send leaves the caller free to be
texted on their next call, and the notice says the send failed rather than blaming the cooldown.

### Call links

Element Call **never creates a room from a link**; it only joins a room whose ID is already in the
URL fragment. So `{{.CallLink}}` is only useful if a real room exists behind it, and the bridge
creates a public, federating, unencrypted room with `history_visibility: joined` regardless of portal defaults.
A caller retrying during the cooldown is not texted again, so they get no new room either: their notice
carries the room (and link) they were last sent, as long as it has at least ten minutes left before its
`room_ttl` cleanup; otherwise one new room is made and reused for the rest of the cooldown. If the text
could not be sent, the room nobody was given is deleted straight away.

**State survives restarts.** Each caller's last reply and room, and every call room still waiting for its
`room_ttl` cleanup, are kept in the bridge database in the fork's own tables (`homestacks_call_reply`,
`homestacks_call_room`, versioned in `homestacks_callstate_version` so upstream's migrations never touch
them). At startup the bridge reloads the cooldowns, cleans up rooms whose TTL passed while it was down, and
reschedules the rest. At expiry, live RTC membership postpones cleanup by ten minutes at a time.
Once idle, the bot removes members and invitations and leaves last. The bridge retries failed cleanup
every `call_bridge.cleanup_retry_interval` and at startup. Only HTTP 403 and 404 are permanent.

Rooms made before this was added (fork releases up to `v0.2609.0-hs.7`) were never recorded and are not
swept. Find them by name and creator with the Synapse admin API and delete them by hand, e.g.

```sh
# rooms named "WhatsApp call from …" / "WhatsApp call with …" / "Incoming WhatsApp call", created by the bridge bot
curl -sH "Authorization: Bearer $ADMIN_TOKEN" \
  "$HS/_synapse/admin/v1/rooms?search_term=WhatsApp%20call&limit=500" |
  jq -r '.rooms[] | select(.creator == "@whatsappbot:example.org") | "\(.room_id)\t\(.name)"'
# then, per room after checking the list:
curl -sX DELETE -H "Authorization: Bearer $ADMIN_TOKEN" -d '{"purge": true}' \
  "$HS/_synapse/admin/v2/rooms/<room_id>"
```

Three things about that room are load-bearing, and each fails in a way that looks like something
else:

- **Members must be allowed to publish their own call membership.** A room created with
  `preset: public_chat` gets `state_default: 50` while a joined caller has `users_default: 0`, so
  Element Call is refused when it writes its membership state and tears the call down within
  milliseconds. From the browser this is indistinguishable from broken media. Both event names are
  granted (`m.rtc.member` and the legacy `org.matrix.msc3401.call.member`) because current clients
  write the legacy one, and granting only the newer name looks right and changes nothing.
- **The user is joined, not invited.** The ring only reaches a joined member, so the bridge joins
  them through the double puppet. Without double puppeting it falls back to an invite and logs a
  warning — calls will not ring until the invite is accepted, which defeats the point.
- **`guest_homeserver_url` is required.** Element Call registers the caller a real account via
  `/register`; left to itself it uses a guest server that federates with nothing, so the link loads
  and then fails exactly when the call starts. The bridge refuses to start rather than hand out
  links that cannot work. It needs a homeserver with open registration that federates with wherever
  the call rooms live — not your main homeserver.

`sendNotificationType=ring` in the link makes Element Call emit the ring notification itself once
the caller is actually in the call, so the bridge needs no ring code and the user is only rung when
there is something to answer.

The homestacks repo's `docs/matrix-call-links.md` has the full derivation, including the dead ends.

Users tweak it per login from the bot DM:

```
!wa call-reply show
!wa call-reply set Hi {{.Name}}, no WhatsApp calls here — use {{.CallLink}}
!wa call-reply clear
!wa call-reply on | off
!wa call-reply reset
```

User messages accept up to 2,000 bytes of text, the five placeholders above and
`{{if .CallLink}}…{{end}}` with any of those fields. The bridge validates them when set and again
before sending. Invalid stored messages and renders exceeding 4,096 bytes fall back to the bridge
default with an info log that omits the message. Configured templates retain full Go template syntax.

`on`/`off` is stored on the login and overrides the bridge-wide `enabled`, in either direction, so one
number can auto-reply while another rings through untouched. `clear` drops the login's message,
`reset` drops both its message and its on/off so it follows the bridge config again; `show` says which
of the two each setting comes from.

With several WhatsApp logins on one Matrix account, each login declines, texts and rings on its own,
with its own cooldown and settings. The command then needs to know which login it is for: name it
first (`!wa call-reply 15550000001 off`, with or without `+`), or run the command in one of that
login's chats. With a single login nothing changes. Without either it refuses and lists every login
with its current on/off rather than guess.

**Outgoing call links.** WhatsApp contacts cannot join a call started in the (encrypted, bridged) portal
room, so instead of pressing call there, run `!wa call link` in the chat's room. The bridge makes a call
room exactly as for an incoming call, texts the chat `invite_message` (same placeholders; `{{.Name}}` is
the chat's name) from the login that owns the chat, and shows that text in the room as your own
message. When the contact opens the link Element Call rings you, as with incoming calls. Works in DMs
and groups, needs `call_link_base_url`, and has no cooldown — it only runs when you ask.

Set upstream's `call_start_notices: false` alongside, otherwise both the upstream "Incoming call" notice
and ours appear.

The fork used to carry a per-chat send limit (`!wa rate-limit`), held messages (`!wa schedule`,
`!wa offline-hours`, `!wa timezone`), frozen chats (`!wa freeze`/`unfreeze`) and deprecated chats
(`!wa deprecate`). They were removed after `v0.2610.0-hs.4`; that tag has the last code. Their tables
(`homestacks_held_message`, `homestacks_frozen_chat`, `homestacks_frozen_event`,
`homestacks_deprecated_chat`, `homestacks_deprecated_event`, plus the version tables
`homestacks_heldmsg_version`, `homestacks_freeze_version` and `homestacks_deprecate_version`) are no
longer read or written and can be dropped. Old `rate_limit` and `offline_hours` keys in portal metadata
are ignored.

## Branches and tags

| Ref | Meaning |
|---|---|
| `main` | Untouched mirror of upstream `main`. Never commit here. |
| `homestacks` | Upstream release tag + fork commits. Advanced by **merging** (`--no-ff`) each new upstream tag, never rebased, so submodule pointers in homestacks stay valid. |
| `vX.Y.Z-hs.N` | Release tag: upstream tag `vX.Y.Z` plus fork revision `N`. `N` bumps only when fork code changes on the same upstream base. |

Images: `ghcr.io/gpdl49/mautrix-whatsapp:<tag>` (and `:homestacks` floating), built from upstream's
unmodified `Dockerfile` by `.github/workflows/publish.yml`.

## Automation

- `.github/workflows/upstream-sync.yml` — daily. Fetches upstream tags, merges the newest release tag not
  yet in `homestacks`, builds, vets and tests, pushes, tags `<tag>-hs.1`, and calls `publish.yml`. On a
  merge conflict the run fails, lists the conflicting files in its summary and stops; GitHub's failed-run
  notification is the alert (issues are disabled on the fork). Resolve by hand (below).
- `.github/workflows/publish.yml` — builds and pushes the image for a `v*-hs.*` tag (on tag push, on
  dispatch, or called by the sync workflow).
- `.github/workflows/go.yml` — upstream's lint workflow, kept as is.
- `.github/workflows/homestacks-test.yml` — runs all tests with the race detector, including
  `third_party/meowcaller` and the FFmpeg video tests, on amd64. `go.yml` only lints.

## Where the fork touches upstream code

All feature code lives in **new files**. Every hook into an upstream file is a single line tagged
`// homestacks:` — `grep -rn 'homestacks:' pkg/` lists them all.

| Upstream file | Hook |
|---|---|
| `pkg/connector/client.go` | registers `handleCallAutoReply` as a second whatsmeow event handler, right after `handleWAEvent`. Stores the per-login call binding, attaches before connect and detaches on failure, disconnect or logout |
| `pkg/connector/handlewhatsapp.go` | signals connect/disconnect and suppresses the legacy 1:1 notice for active call bridges |
| `pkg/connector/connector.go` | stores `callDB` and `callGroups`, and adds `cmdCallReply`, `cmdCall`, `cmdCallBridge` and `cmdGroupCall` to the command list; `startCallState` guard (an `if` with a `return`, three lines after gofmt) in `Start`, right after the `whatsapp` DB upgrade |
| `pkg/connector/config.go` | `CallAutoReply` and `CallBridge` fields, `postProcessCalls()`, both config upgrade helpers and both blocks in `GetConfig` |
| `pkg/connector/example-config.yaml` | `call_bridge:` and `call_auto_reply:` sections appended at the end |
| `pkg/waid/dbmeta.go` | `CallAutoReply` field on `UserLoginMetadata` |

New files:

| File | Purpose |
|---|---|
| `pkg/connector/callbridge*.go` | login binding, adapter factories, commands, call state and audio, private rooms, startup recovery and tests. Hooks into the fork’s `callstate.go` and `callreply.go` |
| `pkg/connector/callbridge_group*.go` | group calls: per-group opt-in and its table, room and notices, `!wa group-call`, tests |
| `pkg/connector/callreply.go` | event handler, decline + text + Matrix notice, dedupe/cooldown tracker with per-caller room reuse |
| `pkg/connector/callroom.go` | per-call Matrix room, power levels, double-puppet join, link builder, TTL cleanup scheduling |
| `pkg/connector/callstate.go` | fork-owned DB tables (own version table) for cooldowns and pending call rooms; startup load and sweep |
| `pkg/connector/callreply_config.go` | `CallAutoReplyConfig`, template parsing/validation, config upgrader |
| `pkg/connector/callreply_command.go` | `!wa call-reply`, per-login selection and on/off resolution |
| `pkg/connector/callinvite.go` | `!wa call`: dial a DM through the call bridge, or with `link` a call room + WhatsApp invite text, mirrored into the portal |
| `pkg/connector/callreply_test.go` | unit tests for the pure parts, the tracker/cooldown logic, and a SQLite round trip of `callstate.go` |
| `pkg/waid/callreply.go` | per-login settings stored in login metadata |

## Upstreaming

The following split covers the older auto-reply and call-link code. The voice bridge
is separate and stays in the fork. Remove its hooks from the auto-reply files first.

| | Upstreamable | Why |
|---|---|---|
| Decline incoming calls + text the caller | **Yes** | Self-contained, no assumptions about anyone's infrastructure. Useful without any call media support. |
| Per-call Matrix room and Element Call link | **No** | Needs a second homeserver with open registration, federation between it and your own, and an SFU. Far too opinionated to ask upstream to carry. |

The split is marked in code: `grep -rn 'call-link:' pkg/` lists every point that
belongs to the second feature. Four hits, and they are not all the same kind —
two in `callreply.go` are the actual seams, both `if` blocks inside
`autoReplyToCall` that can be deleted outright; two in `callreply_config.go`
mark the config fields and the `CallLink` placeholder that go with them.

To prepare an upstream PR, on a branch off upstream `main`:

1. Take `callreply.go`, `callreply_config.go`, `callreply_command.go`,
   `callreply_test.go`, `callstate.go` and `pkg/waid/callreply.go` as they are.
2. Delete `callroom.go`, and delete the two `call-link:` blocks in
   `autoReplyToCall` along with the `room`/`newRoom` variables they share.
   Drop the room fields (`RoomID`, `Link`, `RoomExpiresAt`) from
   `callerEntry`, `reusableRoom`/`recordRoom`, and the `homestacks_call_room`
   table and its functions from `callstate.go`; the cooldown persistence stays.
3. Drop `CallLink` from `callReplyTemplateData`, and the four call-link fields
   (`CallLinkBaseURL`, `GuestHomeserverURL`, `ViaServers`, `RoomTTL`) from
   `CallAutoReplyConfig`, their `helper.Copy` lines, and the
   `guest_homeserver_url` check in `postProcess`.
4. Change the default message, which currently ends in `{{.CallLink}}`. Something
   like `"Hi {{.Name}}, I can't receive WhatsApp calls on this number."`
5. Trim `example-config.yaml` to the surviving keys: `enabled`, `message`,
   `cooldown`, `include_group_calls`.
6. Drop `TestBuildCallLink`, `TestCallRoomMemberEventsArePermitted` and
   `TestCallReplyTrackerReusesRoomDuringCooldown`, and the call-link assertions
   in `TestCallAutoReplyConfigPostProcess` and `TestCallStateStoreRoundTrip`. The rest of the
   tests apply unchanged.
7. Keep the `// homestacks:` hook comments out of it — rename or drop them, they
   are a marker for this fork's merge conflicts and mean nothing upstream.

What is left is: decline the call, render a template, send it, post a notice,
with a per-caller cooldown and a `!wa call-reply` command. Nothing in it refers
to Element Call, Matrix RTC, or a guest homeserver.

Two things worth raising in such a PR rather than hiding: it adds a second
whatsmeow event handler next to `handleWAEvent` (deliberately, so upstream call
handling stays untouched), and it wants `call_start_notices: false` alongside or
users get two notices per call.

## Resolving an upstream merge conflict by hand

```sh
git checkout homestacks
git fetch upstream --tags
git merge --no-ff vX.Y.Z
# fix conflicts — the fork's side is always one `// homestacks:` line or one of the new files above
go build -tags goolm ./... && go vet -tags goolm ./... && go test -tags goolm ./pkg/...
git commit
git push origin homestacks
git tag vX.Y.Z-hs.1 && git push origin vX.Y.Z-hs.1   # publish.yml builds the image
```

If upstream changed something a feature relies on (`handleWAMessage`, `HandleMatrixMessage`'s named `retErr`, `MessageInfoWrapper.GetPortalKey`, `events.Message.UnwrapRaw`, `QueueMatrixEvent`, `matrix.ASIntent`, `RejectCall`, `BasicCallMeta`, `QueueRemoteEvent`,
`commands.FullHandler`, `configupgrade`, `EnsureJoined`, `Client.CreateRoom`/`State`/`LeaveRoom`,
`User.DoublePuppet`, `dbutil` upgrade tables), the build or `go vet` step will say so; fix it in the `callreply*`/`callroom.go`
files rather than in upstream code.

## Building locally

```sh
go build -tags goolm ./...          # pure-Go olm, no libolm needed
go test -tags goolm ./pkg/...
docker build -t mautrix-whatsapp:dev .
```
