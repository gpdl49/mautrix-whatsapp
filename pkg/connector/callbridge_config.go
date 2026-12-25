package connector

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	up "go.mau.fi/util/configupgrade"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

type CallBridgeConfig struct {
	Video                bool          `yaml:"video"`
	VideoEncoders        int           `yaml:"video_encoders"`
	VideoHeight          int           `yaml:"video_height"`
	Enabled              bool          `yaml:"enabled"`
	RingTimeout          time.Duration `yaml:"ring_timeout"`
	CleanupRetryInterval time.Duration `yaml:"cleanup_retry_interval"`
	AuthoriserURL        string        `yaml:"authoriser_url"`

	GroupCalls CallBridgeGroupConfig `yaml:"group_calls"`
}

func upgradeCallBridgeConfig(h up.Helper) {
	h.Copy(up.Bool, "call_bridge", "enabled")
	h.Copy(up.Bool, "call_bridge", "video")
	h.Copy(up.Int, "call_bridge", "video_encoders")
	h.Copy(up.Int, "call_bridge", "video_height")
	h.Copy(up.Str|up.Int, "call_bridge", "ring_timeout")
	h.Copy(up.Str|up.Int, "call_bridge", "cleanup_retry_interval")
	h.Copy(up.Str|up.Null, "call_bridge", "authoriser_url")
	h.Copy(up.Bool, "call_bridge", "group_calls", "enabled")
	h.Copy(up.Int, "call_bridge", "group_calls", "confirm_above")
}

func (c *Config) postProcessCalls() error {
	if err := c.CallAutoReply.postProcess(); err != nil {
		return err
	}
	cfg := &c.CallBridge
	if cfg.VideoEncoders == 0 {
		cfg.VideoEncoders = 4
	}
	if cfg.VideoHeight == 0 {
		cfg.VideoHeight = 480
	}
	if cfg.Video && (cfg.VideoEncoders < 1 || (cfg.VideoHeight != 480 && cfg.VideoHeight != 720)) {
		return errors.New("call_bridge video requires positive video_encoders and video_height of 480 or 720")
	}
	if cfg.RingTimeout == 0 {
		cfg.RingTimeout = 45 * time.Second
	}
	if cfg.CleanupRetryInterval == 0 {
		cfg.CleanupRetryInterval = 10 * time.Minute
	}
	if cfg.RingTimeout < 0 || cfg.CleanupRetryInterval < 0 {
		return errors.New("call_bridge requires positive ring_timeout and cleanup_retry_interval")
	}
	if cfg.GroupCalls.ConfirmAbove < 0 {
		return errors.New("call_bridge.group_calls.confirm_above can't be negative")
	}
	if cfg.AuthoriserURL != "" {
		u, err := url.Parse(cfg.AuthoriserURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("call_bridge.authoriser_url must be an HTTPS URL without credentials, query or fragment")
		}
	}
	return nil
}

var cmdCallBridge = &commands.FullHandler{
	Func: fnCallBridge, Name: "call-bridge", RequiresLogin: true,
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionGeneral,
		Description: "Manage bridged voice calls or call the contact in this DM.",
		Args:        "[_login ID_] <on|off|show|call|video>",
	},
}

// dialContact rings the user in Matrix, then calls the contact of this DM.
func (wa *WhatsAppClient) dialContact(ce *commands.Event, video bool) {
	if video && !wa.Main.Config.CallBridge.Video {
		ce.Reply("Video calling is disabled.")
		return
	}
	if ce.Portal.RoomType != database.RoomTypeDM {
		ce.Reply("Use this command in a WhatsApp DM.")
		return
	}
	peer, err := waid.ParsePortalID(ce.Portal.ID)
	if err != nil || peer.User == "" || (peer.Server != types.DefaultUserServer && peer.Server != types.HiddenUserServer) {
		ce.Reply("This chat does not support calls.")
		return
	}
	r := wa.calls.active.Load()
	if r == nil || !r.loggedIn() {
		ce.Reply("Call bridge for %s is %s. Turn it on with `$cmdprefix call-bridge on`, or send an invite link with `$cmdprefix call link`.",
			callCommandAccount(ce, wa.UserLogin), wa.callStatus(ce))
		return
	}
	if !r.startDirect(peer.ToNonAD().String(), nil, video) {
		ce.Reply("This login is busy or disconnected.")
		return
	}
	ce.Reply("Join the Matrix call to dial the WhatsApp contact.")
}

func (wa *WhatsAppClient) callStatus(ce *commands.Event) string {
	on, err := wa.Main.callDB.optedIn(ce.Ctx, wa.UserLogin.ID)
	switch {
	case err != nil:
		return "unknown (failed to read settings)"
	case !on:
		return "off"
	case !wa.Main.Config.CallBridge.Enabled:
		return "on (disabled by administrator)"
	case wa.calls.active.Load() != nil:
		return "on (active)"
	default:
		return "on (inactive, reconnect or retry on)"
	}
}

func fnCallBridge(ce *commands.Event) {
	var receiver networkid.UserLoginID
	if ce.Portal != nil {
		receiver = ce.Portal.Receiver
	}
	args := ce.Args
	if len(args) == 0 {
		ce.Reply("Usage: `$cmdprefix call-bridge [login ID] <on|off|show|call|video>`")
		return
	}
	owned := ce.User.GetUserLoginIDs()
	loginID, used, err := selectCallReplyLogin(owned, args[0], receiver)
	if err != nil {
		slices.Sort(owned)
		var list strings.Builder
		for _, key := range owned {
			if login := ce.Bridge.GetCachedUserLoginByID(key); login != nil && login.User == ce.User {
				if wa, ok := login.Client.(*WhatsAppClient); ok {
					fmt.Fprintf(&list, "* `%s` — %s\n", key, wa.callStatus(ce))
				}
			}
		}
		ce.Reply("Specify a login with `$cmdprefix call-bridge <login ID> show`.\n\n%s", list.String())
		return
	}
	if used {
		args = args[1:]
	}
	if len(args) != 1 {
		ce.Reply("Usage: `$cmdprefix call-bridge [login ID] <on|off|show|call|video>`")
		return
	}
	login := ce.Bridge.GetCachedUserLoginByID(loginID)
	if login == nil || login.User != ce.User {
		ce.Reply("Login unavailable.")
		return
	}
	wa, ok := login.Client.(*WhatsAppClient)
	if !ok {
		ce.Reply("Login unavailable.")
		return
	}
	switch sub := strings.ToLower(args[0]); sub {
	case "on", "off":
		if sub == "on" && !wa.Main.Config.CallBridge.Enabled {
			ce.Reply("Call bridging is disabled by the administrator.")
			return
		}
		if err = wa.setCalls(ce.Ctx, sub == "on"); err != nil {
			ce.Reply("Could not apply the change. Call bridge is %s.", wa.callStatus(ce))
			return
		}
		fallthrough
	case "show":
		ce.Reply("Call bridge for %s is %s.", callCommandAccount(ce, login), wa.callStatus(ce))
	case "call", "video":
		if ce.Portal == nil || receiver != loginID {
			ce.Reply("Use this command in a WhatsApp DM owned by that login.")
			return
		}
		wa.dialContact(ce, sub == "video")
	default:
		ce.Reply("Usage: `$cmdprefix call-bridge [login ID] <on|off|show|call|video>`")
	}
}
