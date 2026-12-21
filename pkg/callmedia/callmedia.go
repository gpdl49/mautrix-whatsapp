// Package callmedia is the contract between the two halves of the homestacks
// call bridge: pkg/wacall (WhatsApp) and pkg/rtccall (MatrixRTC). The glue in
// pkg/connector joins one leg of each. See CALLS.md.
//
// It deliberately imports neither whatsmeow nor mautrix, so that both halves
// can be built and tested alone.
package callmedia

// Contexts passed to methods that set something up (Place, Answer, Ring,
// WaitAnswered) bound only that setup. Once a call or Leg has been returned,
// cancelling the context must not end it: only Hangup, Cancel, Close or the
// remote side does.
import "context"

// All audio crossing this package is mono float32 PCM in [-1, 1] at SampleRate,
// in frames of exactly FrameSamples. Each half converts to and from its own
// codec, rate and frame size.
const (
	SampleRate   = 16000
	FrameSamples = 320 // 20 ms
)

// Leg is one side of a bridged call whose media is up.
type Leg interface {
	// ID identifies the call on its own network, for logs.
	ID() string
	// ReadFrame returns the next frame heard from the remote side. It blocks
	// until a frame is due, returns silence for gaps, and returns io.EOF once
	// the leg has ended. The returned slice belongs to the caller.
	ReadFrame(ctx context.Context) ([]float32, error)
	// WriteFrame queues one frame to be sent to the remote side. It must not
	// block on the network: when its short buffer is full it drops the oldest
	// audio, so that latency stays bounded. It must not keep the slice.
	WriteFrame(frame []float32) error
	// Hangup ends the leg and tells the network: a WhatsApp leg sends its
	// terminate, a Matrix leg clears its call membership. It is safe to call
	// more than once and after the end.
	Hangup(ctx context.Context) error
	// Done is closed when the leg has ended, whichever side ended it.
	Done() <-chan struct{}
	// EndReason is a short machine-readable reason, valid after Done.
	EndReason() string
}

// WhatsAppCalls places and receives 1:1 calls for one WhatsApp login.
type WhatsAppCalls interface {
	// OnIncoming sets the handler for ringing calls. The handler must return
	// quickly. Implementations are created and given a handler before the login
	// connects: the library's hooks can't be installed on a live connection, so
	// opting in takes effect on the login's next connect.
	OnIncoming(func(IncomingCall))
	// Place rings a user and returns once they are being rung.
	Place(ctx context.Context, peerJID string) (OutgoingCall, error)
	// EndStale ends a call left over from a previous process, given what its
	// RecoveryData returned. The login must be connected. Ending a call that is
	// already over is not an error.
	EndStale(ctx context.Context, recoveryData []byte) error
	// Close hangs up every call and stops handling new ones at once, even while
	// connected. Anything that can only be unhooked while disconnected must be
	// inert after Close.
	Close()
}

// IncomingCall is a WhatsApp call that is ringing.
type IncomingCall interface {
	ID() string
	// RecoveryData is what EndStale needs to end this call after a crash. It is
	// opaque, holds no keys, and is safe to store in the bridge database.
	RecoveryData() []byte
	PeerJID() string
	IsVideo() bool
	// Answer accepts the call as audio only and returns once media is up.
	Answer(ctx context.Context) (Leg, error)
	Reject(ctx context.Context) error
	// Ended is closed if the call stops ringing without being answered here:
	// the caller gave up, or another device answered or declined.
	Ended() <-chan struct{}
	EndReason() string
}

// OutgoingCall is a WhatsApp call that is ringing the other person.
type OutgoingCall interface {
	ID() string
	// RecoveryData is what EndStale needs to end this call after a crash. It is
	// opaque, holds no keys, and is safe to store in the bridge database.
	RecoveryData() []byte
	// WaitAnswered blocks until the peer answers and media is up. It returns an
	// error if they decline, do not answer or ctx ends.
	WaitAnswered(ctx context.Context) (Leg, error)
	Cancel(ctx context.Context) error
}

// MatrixCalls joins MatrixRTC sessions as a Matrix user the bridge controls.
type MatrixCalls interface {
	// Ring joins the room's call as the given participant and rings the room's
	// other members.
	Ring(ctx context.Context, req RingRequest) (MatrixCall, error)
}

// RingRequest says who calls whom, and where.
type RingRequest struct {
	// RoomID is an unencrypted room the participant has already joined and may
	// publish call membership in.
	RoomID string
	// ParticipantMXID is the user to join as: the WhatsApp contact's ghost.
	ParticipantMXID string
	// TargetMXID is the user to ring. Only this user joining counts as an answer.
	TargetMXID string
}

// MatrixCall is a MatrixRTC session the bridge has joined and is ringing.
type MatrixCall interface {
	ID() string
	// WaitAnswered blocks until TargetMXID has joined with a working media
	// connection. It returns an error if they decline or ctx ends.
	WaitAnswered(ctx context.Context) (Leg, error)
	// Cancel stops ringing, clears the call membership and leaves.
	Cancel(ctx context.Context) error
}
