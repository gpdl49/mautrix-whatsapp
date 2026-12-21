package rtccall

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/rs/zerolog"
)

const sfuJoinTimeout = 10 * time.Second

// sfuConn is one connection to the SFU. A call replaces it if the SDK cannot
// resume it.
type sfuConn struct {
	log   zerolog.Logger
	rx    *receiver
	wake  func()
	room  *lksdk.Room
	track *lksdk.LocalTrack

	mu        sync.Mutex
	closed    bool
	lost      bool                     // the session is gone, a new connection is needed
	reason    livekit.DisconnectReason // why, if the SFU ended it
	downSince time.Time                // zero while connected
	evidence  map[string]bool          // identities whose media connection is known to work
	heard     bool                     // somebody's media connection receives our audio
}

// connectSFU joins the LiveKit room and publishes a microphone track. ctx
// bounds the attempt, life the connection.
func connectSFU(ctx, life context.Context, log zerolog.Logger, tok sfuToken, rx *receiver, wake func()) (mediaConn, error) {
	s := &sfuConn{log: log, rx: rx, wake: wake, evidence: map[string]bool{}}
	s.room = lksdk.NewRoom(&lksdk.RoomCallback{
		OnDisconnected: func() {
			s.mu.Lock()
			s.lost, s.reason = true, s.room.DisconnectReason()
			s.markDown()
			s.mu.Unlock()
			wake()
		},
		// The SDK could not resume the session and is about to start a new one
		// with its old token. If the LiveKit room is gone, only a new token
		// brings it back, and Element Call gives up on its own connection two
		// seconds after that, so do not wait for the SDK to find out.
		OnReconnecting: func() {
			s.mu.Lock()
			s.lost = true
			s.markDown()
			s.mu.Unlock()
			wake()
		},
		OnSignalReconnecting:      s.down,
		OnReconnected:             s.up,
		OnParticipantConnected:    func(*lksdk.RemoteParticipant) { wake() },
		OnParticipantDisconnected: func(p *lksdk.RemoteParticipant) { s.forget(p.Identity()) },
		OnLocalTrackSubscribed: func(*lksdk.LocalTrackPublication, *lksdk.LocalParticipant) {
			s.mu.Lock()
			s.heard = true
			s.mu.Unlock()
			wake()
		},
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackPublished:  func(*lksdk.RemoteTrackPublication, *lksdk.RemoteParticipant) { wake() },
			OnTrackSubscribed: s.receive,
			OnConnectionQualityChanged: func(update *livekit.ConnectionQualityInfo, p lksdk.Participant) {
				// The SFU only rates participants whose media connection is up.
				if update.Quality != livekit.ConnectionQuality_LOST {
					s.prove(p.Identity())
				}
			},
		},
	})
	track, err := lksdk.NewLocalTrack(webrtc.RTPCodecCapability{
		MimeType: webrtc.MimeTypeOpus, ClockRate: rtpRate, Channels: 2, SDPFmtpLine: "minptime=10;useinbandfec=1",
	})
	if err != nil {
		return nil, err
	}
	s.track = track

	// The SDK keeps the context it joins with for its own reconnections, so
	// it gets the call's, and the attempt is bounded from outside.
	joined := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				joined <- fmt.Errorf("LiveKit SDK panic: %v", r)
			}
		}()
		err := s.room.JoinWithContextAndToken(life, tok.URL, tok.JWT,
			lksdk.WithAutoSubscribe(false), lksdk.WithConnectTimeout(sfuJoinTimeout),
			lksdk.WithDisableRegionDiscovery(), lksdk.WithLogger(sdkLogger(log)))
		if err == nil {
			_, err = s.room.LocalParticipant.PublishTrack(track, &lksdk.TrackPublicationOptions{
				Name: "microphone", Source: livekit.TrackSource_MICROPHONE, DisableDTX: true,
			})
		}
		joined <- err
	}()
	ctx, cancel := context.WithTimeout(ctx, sfuJoinTimeout+5*time.Second)
	defer cancel()
	select {
	case err = <-joined:
		if err == nil {
			return s, nil
		}
		s.close()
		return nil, fmt.Errorf("join the SFU: %w", scrub(err))
	case <-ctx.Done():
		// Leave as soon as the join returns, so that no participant is left.
		go func() {
			<-joined
			s.close()
		}()
		return nil, fmt.Errorf("join the SFU: %w", ctx.Err())
	}
}

func (s *sfuConn) markDown() {
	if s.downSince.IsZero() {
		s.downSince = time.Now()
	}
}

func (s *sfuConn) down() {
	s.mu.Lock()
	s.markDown()
	s.mu.Unlock()
	s.wake()
}

func (s *sfuConn) up() {
	s.mu.Lock()
	if !s.lost {
		s.downSince = time.Time{}
	}
	s.mu.Unlock()
	s.wake()
}

// status returns since when the connection is down, or zero while it is up, and
// whether it has to be replaced.
func (s *sfuConn) status() (downSince time.Time, lost bool, reason livekit.DisconnectReason) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.downSince, s.lost, s.reason
}

func (s *sfuConn) prove(identity string) {
	s.mu.Lock()
	known := s.evidence[identity]
	s.evidence[identity] = true
	s.mu.Unlock()
	if !known {
		s.wake()
	}
}

func (s *sfuConn) forget(identity string) {
	s.mu.Lock()
	delete(s.evidence, identity)
	s.mu.Unlock()
	s.wake()
}

// present returns which of the given identities are connected, whether one of
// them has a working media connection, and subscribes to their audio.
func (s *sfuConn) present(identities map[string]bool) (here map[string]bool, working bool) {
	here = map[string]bool{}
	others := false
	for _, p := range s.room.GetRemoteParticipants() {
		if !identities[p.Identity()] {
			others = true
			continue
		}
		here[p.Identity()] = true
		for _, pub := range p.TrackPublications() {
			remote, ok := pub.(*lksdk.RemoteTrackPublication)
			if ok && remote.Kind() == lksdk.TrackKindAudio && !remote.IsSubscribed() {
				if err := remote.SetSubscribed(true); err != nil {
					s.log.Debug().Err(scrub(err)).Msg("Failed to subscribe to call audio")
				}
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for identity := range here {
		working = working || s.evidence[identity]
	}
	// A subscription only completes over a working media connection, but the
	// SFU does not say whose it is. A muted user sends no audio, so this is
	// what notices them quickly.
	working = working || (s.heard && len(here) > 0 && !others)
	return
}

// receive feeds one audio track to the receiver until it ends.
func (s *sfuConn) receive(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, p *lksdk.RemoteParticipant) {
	if track.Kind() != webrtc.RTPCodecTypeAudio {
		return
	}
	sid, identity := pub.SID(), p.Identity()
	heard, err := s.rx.add(sid, identity)
	if err != nil {
		s.log.Warn().Err(err).Msg("Failed to create audio decoder")
		return
	}
	s.wake()
	go func() {
		defer s.rx.remove(sid, heard)
		for {
			pkt, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			s.prove(identity)
			heard.jitter.push(pkt.SequenceNumber, pkt.Timestamp, pkt.Payload, time.Now())
		}
	}()
}

func (s *sfuConn) send(packet []byte) {
	_ = s.track.WriteSample(media.Sample{Data: packet, Duration: frameTime}, nil)
}

// close leaves the room. It waits briefly for the SFU to be told.
func (s *sfuConn) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }() // the SDK may be half set up
		s.room.Disconnect()
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}
}

func removedByServer(reason livekit.DisconnectReason) bool {
	return reason == livekit.DisconnectReason_PARTICIPANT_REMOVED || reason == livekit.DisconnectReason_DUPLICATE_IDENTITY
}
