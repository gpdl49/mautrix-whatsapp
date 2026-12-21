# Bridged WhatsApp voice calls (work in progress)

A homestacks fork feature. Audio-only 1:1 calls between WhatsApp and Element, in both directions.

## Shape

```
WhatsApp ⇄ pkg/wacall ⇄ callmedia.Leg ⇄ pkg/connector/callbridge*.go ⇄ callmedia.Leg ⇄ pkg/rtccall ⇄ LiveKit SFU ⇄ Element
           (meowcaller)                  (glue, state, commands)                       (MatrixRTC)
```

| Package | Job |
|---|---|
| `pkg/callmedia` | The interfaces between the parts. Change it only by agreement; everything else builds on it. |
| `pkg/wacall` | WhatsApp side, on `third_party/meowcaller` through a `replace` in `go.mod`. |
| `pkg/rtccall` | MatrixRTC side: token from the authoriser, call membership, ring, LiveKit audio. |
| `pkg/connector/callbridge*.go` | Call state machine, call rooms, config, `!wa` commands, WhatsApp/Matrix pairing. |

## Decisions

- **One private, unencrypted room per call, not the portal.** Portals are encrypted, so a call there
  would need per-participant media keys sent over Olm from a ghost, and ghosts have no crypto device.
  The room is invite-only, holds just the contact's ghost, the bot and the user, and is deleted after
  the call. Audio is still encrypted in transit; our own SFU and this bridge can see it.
- **Off unless a login opts in.** `call_bridge.enabled` defaults to false and `!wa call-bridge on`
  enables one login. For a login that has not opted in, nothing may be hooked into its WhatsApp
  client and its calls must behave exactly as before.
- **Incoming:** ring Matrix first; answer WhatsApp only once the user has joined with working media.
  If Matrix cannot be rung, fall back to the existing call auto-reply for that login.
- **Outgoing:** `!wa call-bridge call` in a DM portal rings the user on Matrix first, then places the
  WhatsApp call once they have joined.
- **Either side ending ends both.** No path may leave a WhatsApp call or a Matrix membership open,
  including a bridge restart.
- One bridged call at a time per login. Audio only; video offers are answered as audio.
