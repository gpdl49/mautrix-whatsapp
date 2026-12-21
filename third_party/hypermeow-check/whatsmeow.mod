module go.mau.fi/mautrix-whatsapp/third_party/hypermeow-check

go 1.26.0

toolchain go1.27.5

require (
	github.com/lib/pq v1.12.3
	github.com/polymorfa/libsignal-protocol-go v0.2.3-0.20261204115741-f1acc0eb51ba
	github.com/rs/zerolog v1.35.1
	go.mau.fi/libsignal v0.2.3
	go.mau.fi/mautrix-whatsapp v0.0.0
	go.mau.fi/util v0.12.0
	go.mau.fi/whatsmeow v0.0.0-20261216125811-64f1e9c15737
	google.golang.org/protobuf v1.36.12
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/beeper/argo-go v1.1.2 // indirect
	github.com/coder/websocket v1.8.16 // indirect
	github.com/elliotchance/orderedmap/v3 v3.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-colorable v0.1.14 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/petermattis/goid v0.0.0-20261216001037-62aa10022a66 // indirect
	github.com/vektah/gqlparser/v2 v2.5.27 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/exp v0.0.0-20261214193729-c46b427933ef // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)

replace go.mau.fi/mautrix-whatsapp => ../..
