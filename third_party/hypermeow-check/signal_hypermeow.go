//go:build hypermeow

package main

import (
	"context"

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"github.com/polymorfa/libsignal-protocol-go/groups"
	"github.com/polymorfa/libsignal-protocol-go/keys/identity"
	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/util/optional"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
)

const library = "hypermeow"

func makeBundle(dev *store.Device, pre *keys.PreKey) *prekey.Bundle {
	return prekey.NewBundle(
		dev.RegistrationID, uint32(dev.LID.Device),
		optional.NewOptionalUint32(pre.KeyID), dev.SignedPreKey.KeyID,
		ecc.NewDjbECPublicKey(*pre.Pub), ecc.NewDjbECPublicKey(*dev.SignedPreKey.Pub), *dev.SignedPreKey.Signature,
		identity.NewKey(ecc.NewDjbECPublicKey(*dev.IdentityKey.Pub)),
	)
}

// groupEncrypt returns a sender key distribution message and the encrypted padded text.
func groupEncrypt(ctx context.Context, dev *store.Device, group types.JID, padded []byte) (skdm, ciphertext []byte) {
	builder := groups.NewGroupSessionBuilder(dev, store.SignalProtobufSerializer)
	name := protocol.NewSenderKeyName(group.String(), dev.LID.SignalAddress())
	dist := must(builder.Create(ctx, name))
	msg := must(groups.NewGroupCipher(builder, name, dev).Encrypt(ctx, padded))
	return dist.Serialize(), msg.(*protocol.SenderKeyMessage).SignedSerialize()
}
