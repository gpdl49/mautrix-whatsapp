package callmedia

import (
	"context"
	"errors"
)

// ErrGroupHasCall is returned by WaitAnswered when WhatsApp refused a new call
// because the group is already in one.
var ErrGroupHasCall = errors.New("the group already has a call")

// Group calls are an optional extension. The glue finds them with a type
// assertion on a WhatsAppCalls, so 1:1-only implementations need no change.
//
// A group call is one Leg carrying the mix of everyone else in the call. A
// later version that gives each participant their own Matrix user can add
// another optional interface on the leg, keyed by GroupParticipant.ID.

// GroupCalls places and receives WhatsApp group calls for one login. It shares
// the login's single call slot with 1:1 calls.
type GroupCalls interface {
	// OnGroup enables incoming group calls. Without it, or with a zero value,
	// they are left completely alone.
	OnGroup(GroupHandlers)
	// PlaceGroup starts a call bound to a group and rings exactly the given
	// members. It returns once they are being rung. The leg from WaitAnswered,
	// which returns as soon as the first member joins, is a GroupLeg.
	PlaceGroup(ctx context.Context, groupJID string, members []string) (OutgoingCall, error)
}

// GroupHandlers must all return quickly.
type GroupHandlers struct {
	// Wanted reports whether calls in this group should ring. Nothing at all is
	// sent to WhatsApp for a call in any other group.
	Wanted func(groupJID string) bool
	// Ring is called for a group call this login has been invited into.
	Ring func(IncomingGroupCall)
	// Unanswerable is called when WhatsApp only announced a call in a wanted
	// group. It gives a linked device no known way to join such a call.
	Unanswerable func(callID, groupJID string)
}

// IncomingGroupCall is a group call that is ringing. PeerJID is whoever started
// it. Reject only stops the ringing here: it tells WhatsApp nothing, so the call
// carries on for the others and keeps ringing on the user's phone.
type IncomingGroupCall interface {
	IncomingCall
	GroupJID() string
	// JoinRecoveryData replaces RecoveryData from just before Answer: until then
	// there is nothing to leave, and EndStale does nothing with RecoveryData.
	JoinRecoveryData() []byte
}

// GroupLeg is the Leg of a group call. Hangup leaves the call.
type GroupLeg interface {
	Leg
	// Participants lists the other people WhatsApp says are in the call or
	// being rung.
	Participants() []GroupParticipant
}

// GroupParticipant is one other person in a group call.
type GroupParticipant struct {
	// ID is their user JID, usually a LID. It is stable for the whole call.
	ID string
	// PhoneJID is their phone number JID, if WhatsApp sent it.
	PhoneJID  string
	Connected bool
}
