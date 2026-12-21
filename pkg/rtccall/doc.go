// Package rtccall is the Matrix half of the homestacks call bridge. It joins a
// room's MatrixRTC call as a WhatsApp contact's ghost, rings one user and
// carries 16 kHz audio and optional camera tracks through a LiveKit SFU.
// See CALLS.md for the callmedia interfaces and configuration.
//
// # What current clients do
//
// Read from source, and then checked by ringing a real Element Web, against
// what the ESS chart 26.12.4 deploys: Synapse v1.167.1, lk-jwt-service 0.11.0,
// LiveKit v1.14.0, Element Web v1.12.38 with Element Call 0.30.2 and
// matrix-js-sdk 45.4.0. Element X iOS 26.12.3 and Android v26.12.3 embed the
// same Element Call; they have only been read.
//
// Encryption. In a room without encryption, media is not encrypted either:
// Element Call picks E2eeType.NONE [1] and the native clients' core forbids it
// [2]. So a plain LiveKit participant is enough. In an encrypted room it would
// not be: every device would need media keys sent over Olm.
//
// Membership. All of them default to the state event
// org.matrix.msc3401.call.member with the state key _@user:server_DEVICE_m.call
// [3]. The m.rtc.member sticky events of newer MSC4143 are opt-in. A membership
// lasts until (created_ts or origin_server_ts) + expires; an empty object ends
// it. Element does not list, unmute or count a LiveKit participant without a
// live membership, though it does connect to them.
//
// Transports. The homeserver lists them at /_matrix/client/v1/rtc/transports
// [4]. With focus_selection multi_sfu each member publishes on the transport in
// its own foci_preferred, and the others follow it there. Element Web puts
// only a url there, so livekit_service_url cannot be relied upon when reading.
//
// Tokens. lk-jwt-service [5] has two ways to get one, for the same LiveKit
// room, but with different identities:
//
//   - POST {livekit_service_url}/sfu/get with an OpenID token, as used here:
//     identity "@user:server:DEVICE".
//   - POST /_matrix/client/v1/rtc/livekit/get_token on the homeserver, as used
//     by Element, and here if the first is missing: identity
//     base64(sha256(["@user:server","@user:server:DEVICE"])).
//
// Only this service can create LiveKit rooms (room.auto_create is off). After
// an SFU restart a client needs a new token to get back in. Element Call keeps
// trying its old one for about two seconds, and gives up if the room is not
// there again, so this package reconnects within a fraction of a second. If the
// SFU is away for longer, Element's side of the call is lost.
//
// Ghosts. An appservice's as_token with ?user_id= gets an OpenID token for a
// ghost, and passes the homeserver's token endpoint. The ghost must be in the
// room. It needs no device: the device ID is only a name in these requests. The
// bridge bot can be the participant in the same way.
//
// Ringing. An org.matrix.msc4075.rtc.notification message with
// notification_type ring, m.mentions naming the user, and an m.reference
// relation to the caller's membership event [6]. Element Web drops it if it is
// more than 15 seconds old or the membership is not there. It stops ringing
// when the last membership goes. A decline is an org.matrix.msc4310.rtc.decline
// message with an m.reference relation to the notification.
//
// Crashes. A delayed event [7] clears the membership 30 seconds after the last
// restart. Synapse needs max_event_delay_duration for that, which the ESS chart
// sets. Without it a warning is logged, and a stale membership lasts up to
// [memberExpiry] unless [Client.ClearStale] or the room's cleanup removes it.
//
// Not needed today, but coming: matrix-js-sdk can already ignore notifications
// in rooms without an org.matrix.msc4143.rtc.slot state event, which Element
// Web 1.12.38 keeps behind the feature_matrixrtc_slots labs flag.
//
// # What the room needs
//
//   - No m.room.encryption event.
//   - The ghost and the target joined, both allowed to send
//     org.matrix.msc3401.call.member state events and messages.
//   - An entry in the target's m.direct account data. Without one Element Web
//     says "Group call started" rather than "Incoming voice call".
//
// # What counts as answered
//
// A live membership of the target, its LiveKit participant, and a sign that
// the participant's media connection works: audio from it, a connection
// quality report (LiveKit only sends those for connected participants), or
// somebody receiving our audio while nobody else is there. A muted user has
// answered. Other users are ignored, and all the target's devices are heard.
// The call ends when the last of them leaves.
//
// # Audio
//
// LiveKit carries Opus at 48 kHz. Encoder and decoder are pion/opus, which is
// pure Go like the LiveKit SDK, so the image needs no extra packages. Its
// encoder has only the CELT mode at this rate, and at 32 kbit/s it is clearly
// worse than libopus (PESQ-WB of two synthetic voices: 3.3 and 3.6, against
// 4.5 and 4.6). At the 64 kbit/s used here it scores 4.2 and 4.4.
//
// Received audio waits 60 ms in a jitter buffer, at most 200 ms. Audio to send
// waits in a queue of at most five frames. Silence is sent when there is none.
//
// # Privacy
//
// Ghost user IDs contain phone numbers, and end up in state keys, URLs,
// homeserver errors and LiveKit identities. Errors from this package are
// scrubbed, and it logs only room and event IDs above debug level.
//
// [1]: https://github.com/element-hq/element-call/blob/v0.30.2/src/e2ee/sharedKeyManagement.ts
// [2]: https://github.com/element-hq/matrix-rust-rtc/blob/8f3206c/ARCHITECTURE.md
// [3]: https://github.com/matrix-org/matrix-js-sdk/blob/v45.4.0/src/matrixrtc/membershipData/session.ts
// [4]: https://github.com/matrix-org/matrix-spec-proposals/pull/4143
// [5]: https://github.com/element-hq/lk-jwt-service/blob/v0.11.0/src/handler.rs
// [6]: https://github.com/element-hq/element-web/blob/v1.12.38/apps/web/src/toasts/IncomingCallToast.tsx
// [7]: https://github.com/matrix-org/matrix-spec-proposals/pull/4140
package rtccall
