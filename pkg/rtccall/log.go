package rtccall

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sync"

	"github.com/go-logr/logr"
	protologger "github.com/livekit/protocol/logger"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
)

// Ghost user IDs contain phone numbers, and they appear in state keys, request
// URLs, homeserver error texts and LiveKit identities. Nothing from those
// sources may be logged above debug level or returned without scrubbing.

var (
	tokenPattern = regexp.MustCompile(`(access_token|token|jwt)=[^&"\s]+|eyJ[\w-]+\.[\w-]+\.[\w-]+`)
	mxidPattern  = regexp.MustCompile(`(@|%40)[^\s:"'%]+(:|%3A)[^\s"'/?,]+`)
)

func scrubText(s string) string {
	return mxidPattern.ReplaceAllString(tokenPattern.ReplaceAllString(s, "[token]"), "[user]")
}

// scrubbed keeps the original error for errors.Is, but not its text.
type scrubbed struct {
	msg string
	err error
}

func (e *scrubbed) Error() string { return e.msg }
func (e *scrubbed) Unwrap() error { return e.err }

func scrub(err error) error {
	if err == nil {
		return nil
	}
	var done *scrubbed
	if errors.As(err, &done) {
		return err
	}
	var httpErr mautrix.HTTPError
	if errors.As(err, &httpErr) {
		if httpErr.RespError != nil && httpErr.Response != nil {
			return &scrubbed{fmt.Sprintf("homeserver returned %s (HTTP %d)", httpErr.RespError.ErrCode, httpErr.Response.StatusCode), err}
		} else if httpErr.Response != nil {
			return &scrubbed{fmt.Sprintf("homeserver returned HTTP %d", httpErr.Response.StatusCode), err}
		}
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return &scrubbed{"request failed: " + scrubText(urlErr.Err.Error()), err}
	}
	return &scrubbed{scrubText(err.Error()), err}
}

var silenceOnce sync.Once

// silenceSDK stops the LiveKit SDK's process-wide logger, which writes to
// stderr by default and which its WebRTC stack uses whatever the room's logger
// is. This package is the SDK's only user in the bridge.
func silenceSDK() {
	silenceOnce.Do(func() { lksdk.SetLogger(protologger.GetDiscardLogger()) })
}

// sdkLogger sends a room's SDK messages to our log at debug level. The
// structured fields are dropped, as they include identities and tokens.
func sdkLogger(log zerolog.Logger) protologger.Logger {
	return protologger.LogRLogger(logr.New(sdkSink{log}))
}

type sdkSink struct{ log zerolog.Logger }

func (s sdkSink) Init(logr.RuntimeInfo)          {}
func (s sdkSink) Enabled(level int) bool         { return s.log.GetLevel() <= zerolog.DebugLevel }
func (s sdkSink) WithValues(...any) logr.LogSink { return s }
func (s sdkSink) WithName(string) logr.LogSink   { return s }
func (s sdkSink) Info(_ int, msg string, _ ...any) {
	s.log.Debug().Str("sdk", scrubText(msg)).Msg("LiveKit")
}
func (s sdkSink) Error(err error, msg string, _ ...any) {
	evt := s.log.Debug().Str("sdk", scrubText(msg))
	if err != nil {
		evt = evt.Str("sdk_error", scrubText(err.Error()))
	}
	evt.Msg("LiveKit")
}
