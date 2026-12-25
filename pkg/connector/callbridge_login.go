package connector

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/callmedia"
	"go.mau.fi/mautrix-whatsapp/pkg/rtccall"
	"go.mau.fi/mautrix-whatsapp/pkg/wacall"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// Integration points. Never suppress auto-reply if either adapter is absent.
func newWhatsAppCalls(client *whatsmeow.Client, log zerolog.Logger) callmedia.WhatsAppCalls {
	return wacall.New(client, log)
}

func newMatrixCalls(wc *WhatsAppConnector, log zerolog.Logger) callmedia.MatrixCalls {
	mx, ok := wc.Bridge.Matrix.(*matrix.Connector)
	if !ok {
		return nil
	}
	return rtccall.New(rtccall.Config{Intent: mx.AS.Intent, AuthoriserURL: wc.Config.CallBridge.AuthoriserURL, Log: log})
}

type callBridgeBinding struct {
	mu     sync.Mutex
	client *whatsmeow.Client
	active atomic.Pointer[callBridgeRun]
}

type callFactories struct {
	whatsapp func(*whatsmeow.Client, zerolog.Logger) callmedia.WhatsAppCalls
	matrix   func(*WhatsAppConnector, zerolog.Logger) callmedia.MatrixCalls
}

var bridgeFactories = callFactories{newWhatsAppCalls, newMatrixCalls}

func (wa *WhatsAppClient) connectCalls(ctx context.Context, factories callFactories) {
	if !wa.Main.Config.CallBridge.Enabled || wa.Main.Bridge.Background {
		return
	}
	wa.calls.mu.Lock()
	defer wa.calls.mu.Unlock()
	wa.calls.client = wa.Client
	on, err := wa.Main.callDB.optedIn(ctx, wa.UserLogin.ID)
	if err != nil || (on && wa.attachCalls(ctx, factories) != nil) {
		wa.Main.Bridge.Log.Warn().Msg("Call bridge unavailable, retaining normal call handling")
	}
}

func (wa *WhatsAppClient) setCalls(ctx context.Context, on bool) error {
	wa.calls.mu.Lock()
	defer wa.calls.mu.Unlock()
	if on && !wa.Main.Config.CallBridge.Enabled {
		return errors.New("call bridge disabled by administrator")
	}
	if err := wa.Main.callDB.opt(ctx, wa.UserLogin.ID, on); err != nil {
		return err
	}
	if !on {
		wa.detachCalls()
		return nil
	}
	return wa.attachCalls(ctx, bridgeFactories)
}

// Called with the binding locked. No WhatsApp factory or handler at all
// until both the administrator and this particular login have opted in.
func (wa *WhatsAppClient) attachCalls(ctx context.Context, factories callFactories) error {
	cli := wa.calls.client
	if cli == nil || wa.calls.active.Load() != nil {
		return nil
	}
	store := wa.Main.callDB
	pending, err := store.pending(ctx, wa.UserLogin.ID)
	if err != nil {
		return err
	}
	br := wa.Main.Bridge
	log := br.Log.With().Str("component", "call_bridge").Logger()
	mx := factories.matrix(wa.Main, log)
	if mx == nil {
		return errors.New("no Matrix call adapter")
	}
	calls := factories.whatsapp(cli, log)
	if calls == nil {
		return errors.New("no WhatsApp call adapter")
	}
	// Logout clears wa.Client. Keep this connection's immutable references
	// for the worker, including the existing auto-reply implementation.
	view := &WhatsAppClient{Main: wa.Main, UserLogin: wa.UserLogin, Client: cli}
	runCtx, stop := context.WithCancel(br.BackgroundCtx)
	run := &callBridgeRun{
		ctx: runCtx, stop: stop, log: log, cfg: wa.Main.Config.CallBridge, login: wa.UserLogin.ID,
		wa: calls, mx: mx, store: store, stale: pending, loggedIn: cli.IsLoggedIn,
		open: view.openBridgeRoom, remove: wa.Main.removeBridgeRoom, notice: view.bridgeNotice, fallback: view.bridgeFallback,
	}
	run.enableVideo()
	calls.OnIncoming(func(offer callmedia.IncomingCall) {
		if callReplies.markCall(time.Now(), string(run.login), offer.ID()) {
			run.start(offer.PeerJID(), offer)
		}
	})
	if busy, ok := calls.(interface{ OnBusy(func(wacall.BusyOffer)) }); ok {
		busy.OnBusy(run.busyOffer)
	}
	wa.attachGroups(ctx, run)
	wa.calls.active.Store(run)
	if cli.IsLoggedIn() {
		run.connected()
	}
	return nil
}

func (wa *WhatsAppClient) detachCalls() {
	if r := wa.calls.active.Swap(nil); r != nil {
		r.close()
	}
}

func (wa *WhatsAppClient) disconnectCalls() {
	wa.calls.mu.Lock()
	defer wa.calls.mu.Unlock()
	wa.calls.client = nil
	wa.detachCalls()
}

// WhatsApp transient disconnects auto-reconnect on the same client.
func (wa *WhatsAppClient) callsConnected(connected bool) {
	if r := wa.calls.active.Load(); r != nil {
		if connected {
			r.connected()
		} else {
			r.interrupt()
		}
	}
}

func (wa *WhatsAppClient) bridgingCall(group types.JID) bool {
	return group.IsEmpty() && wa.calls.active.Load() != nil
}

func (wa *WhatsAppClient) bridgeFallback(ctx context.Context, offer callmedia.IncomingCall) {
	if _, group := offer.(callmedia.IncomingGroupCall); group {
		return // Never text whoever started a group call.
	}
	enabled, message := wa.callAutoReplySettings()
	if !enabled {
		return
	}
	peer, err := types.ParseJID(offer.PeerJID())
	if err != nil || peer.User == "" || (peer.Server != types.HiddenUserServer && peer.Server != types.DefaultUserServer) {
		return
	}
	media := "audio"
	if offer.IsVideo() {
		media = "video"
	}
	ctx, cancel := context.WithTimeout(ctx, cleanupTimeout)
	defer cancel()
	// The offer has already been rejected through the call adapter.
	wa.sendCallReply(ctx, types.BasicCallMeta{CallID: offer.ID(), CallCreator: peer}, media, message, false)
}

func (wa *WhatsAppClient) bridgeNotice(key, peer, body string) {
	ctx := wa.Main.Bridge.BackgroundCtx
	if ctx.Err() != nil || wa.Main.Bridge.IsStopping() {
		return
	}
	if group, ok := groupJID(peer); ok {
		wa.groupNotice(group, body)
		return
	}
	_, _, dm := wa.callPeer(ctx, peer)
	if dm.IsEmpty() {
		return
	}
	now := time.Now()
	res := wa.UserLogin.QueueRemoteEvent(&simplevent.Message[string]{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventMessage, PortalKey: wa.makeWAPortalKey(dm),
			Sender: bridgev2.EventSender{IsFromMe: true}, CreatePortal: true, Timestamp: now, StreamOrder: now.Unix(),
		},
		ID: waid.MakeFakeMessageID(dm, dm, "call-bridge-"+key), Data: body,
		ConvertMessageFunc: convertBridgeNotice,
	})
	if !res.Success {
		wa.Main.Bridge.Log.Warn().Str("call_id", key).Msg("Failed to queue call notice")
	}
}

func convertBridgeNotice(_ context.Context, _ *bridgev2.Portal, _ bridgev2.MatrixAPI, body string) (*bridgev2.ConvertedMessage, error) {
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgNotice, Body: body},
	}}}, nil
}
