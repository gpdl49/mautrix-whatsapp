//go:build !hypermeow

package main

import (
	"context"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/groups"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/protocol"
	"go.mau.fi/libsignal/util/optional"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
)

const library = "whatsmeow"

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
