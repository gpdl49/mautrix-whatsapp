# End-to-end tests

`e2e_test.go` rings a real Element Web in headless Chromium, through a real Synapse, lk-jwt-service and
LiveKit, and checks that a tone gets through both ways. It needs all four running locally, so it is
behind the `rtccall_e2e` build tag and is skipped if the variables below are missing.

```sh
E2E_HOMESERVER=http://localhost:18008 E2E_SERVER_NAME=localhost:18448 E2E_AS_TOKEN=… \
E2E_ELEMENT=http://localhost:18080 E2E_SFU_PIDFILE=/path/to/livekit.pid PLAYWRIGHT_DIR=/path/with/node_modules \
go test -tags goolm,rtccall_e2e -count=1 -v -run TestE2E ./pkg/rtccall
```

`E2E_DEBUG=1` and `DRIVER_DEBUG=1` add the package's debug log and the browser's console.

- **Synapse**: open registration, `max_event_delay_duration: 24h`, and `msc4143_enabled`,
  `msc4222_enabled`, `msc4502_enabled` and `msc4512_enabled` under `experimental_features`. Under
  `matrix_rtc`: `advertise_msc4195_stable: true` and two `transports`, `livekit` with `url` and
  `livekit_service_url`, and `m.livekit` with `url`. The server name must be reachable over TLS, as the
  authoriser checks OpenID tokens over federation: `localhost:<port>` with a self-signed certificate
  will do.
- **Appservices**: the bridge, with `sender_localpart: whatsappbot`, `rate_limited: false` and the user
  namespace `@whatsapp_.*`; and lk-jwt-service, as in its deployment guide.
- **lk-jwt-service**: `LIVEKIT_INSECURE_SKIP_VERIFY_TLS` for that certificate, and
  `LIVEKIT_CS_API_URL_OVERRIDES` for the homeserver.
- **LiveKit**: `room.auto_create: false` and the webhook to lk-jwt-service. Something must start it
  again about a second after it is killed, and keep its PID in the PID file.
- **Element Web**: a release tarball served over HTTP, with `force_verification: false`.
- **Playwright**: `playwright-core` with a matching Chromium.

The browser's microphone is an oscillator, as Chromium's own fake device hangs on macOS without
microphone permission. Everything after it is real.
