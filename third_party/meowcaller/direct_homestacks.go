// homestacks: Direct adapter additions (media panic reporting, peer RTCP count).
package meowcaller

import (
	"fmt"
	"runtime"
	"runtime/debug"

	"github.com/rs/zerolog"
)

// SetPanicLogger sets the logger that reports recovered media panics. The
// engine's own logger stays silent: it logs JIDs at info level.
func (d *Direct) SetPanicLogger(l zerolog.Logger) { d.panicLog = l }

// reportMediaPanic logs a recovered panic at warn and its stack at debug.
// A panic value can carry packet bytes (a formatted slice, say), so only
// runtime errors keep their message; anything else is reduced to its type.
func (e *engine) reportMediaPanic(v any) {
	d := e.direct
	if d == nil {
		return
	}
	d.panicLog.Warn().Str("panic", panicSummary(v)).Msg("Recovered call media panic")
	d.panicLog.Debug().Bytes("stack", debug.Stack()).Msg("Call media panic stack")
}

func panicSummary(v any) string {
	if err, ok := v.(runtime.Error); ok {
		return err.Error()
	}
	return fmt.Sprintf("%T", v)
}

// countPeerRTCP counts one authenticated RTCP packet from the peer. A muted
// peer still sends sender reports, so this shows it is present.
func (e *engine) countPeerRTCP() {
	if d := e.direct; d != nil {
		d.Stats.RTCPIn.Add(1)
	}
}
