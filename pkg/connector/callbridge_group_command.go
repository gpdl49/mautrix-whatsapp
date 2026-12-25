package connector

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	mc "github.com/purpshell/meowcaller"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

const groupCallUsage = "Usage, in a WhatsApp group: `$cmdprefix group-call [login ID] [ring on|ring off|show]`. Without a setting, it calls everyone in the group."

var cmdGroupCall = &commands.FullHandler{
	Func: fnGroupCall, Name: "group-call", RequiresLogin: true, RequiresPortal: true,
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionGeneral,
		Description: "Call everyone in this WhatsApp group, or choose whether its calls ring here.",
		Args:        "[_login ID_] [ring on|ring off|show]",
	},
}

// groupCallMembers lists who a call in this group would ring. ok is false if
// the login is not in the group.
func groupCallMembers(info *types.GroupInfo, own ...types.JID) (members []string, ok bool) {
	isOwn := func(jid types.JID) bool {
		for _, o := range own {
			if !jid.IsEmpty() && jid.ToNonAD() == o.ToNonAD() {
				return true
			}
		}
		return false
	}
	for _, p := range info.Participants {
		if isOwn(p.JID) || isOwn(p.LID) || isOwn(p.PhoneNumber) {
			ok = true
			continue
		}
		jid := p.LID
		if jid.IsEmpty() {
			jid = p.JID
		}
		members = append(members, jid.ToNonAD().String())
	}
	return
}

// checkGroupStart decides whether a start command may ring these people. A
// large group needs its exact size repeated, which also catches a group that
// changed in between.
func checkGroupStart(people, confirmAbove int, args []string) string {
	switch {
	case people < 2:
		return "This group has too few other people for a group call. Call them from their own chat."
	case people > mc.MaxGroupTargets:
		return fmt.Sprintf("This would ring %d people. WhatsApp allows at most %d, so start it on your phone.", people, mc.MaxGroupTargets)
	case len(args) == 0 && people <= confirmAbove:
		return ""
	case len(args) == 1 && args[0] == strconv.Itoa(people):
		return ""
	default:
		return fmt.Sprintf("This will ring all %d other people in the group. To go ahead: `$cmdprefix group-call %d`", people, people)
	}
}

// groupCallAccount names the login by number only if there is a choice. Others
// may read the room the command was given in.
func groupCallAccount(ce *commands.Event, login *bridgev2.UserLogin) string {
	if len(ce.User.GetUserLoginIDs()) < 2 {
		return "your login"
	}
	return callReplyAccount(login)
}

func fnGroupCall(ce *commands.Event) {
	args := ce.Args
	group, err := waid.ParsePortalID(ce.Portal.ID)
	if err != nil || group.User == "" || group.Server != types.GroupServer {
		ce.Reply("Use this command in a WhatsApp group.")
		return
	}
	first := ""
	if len(args) > 0 {
		first = args[0]
	}
	loginID, used, err := selectCallReplyLogin(ce.User.GetUserLoginIDs(), first, ce.Portal.Receiver)
	if err != nil {
		ce.Reply("You have several WhatsApp logins. Name the one to use, for example `$cmdprefix group-call <login ID>`.")
		return
	}
	if used {
		args = args[1:]
	}
	// Without a setting, call the group. "start" is the older spelling.
	if len(args) > 0 && strings.EqualFold(args[0], "start") {
		args = args[1:]
	}
	if len(args) == 0 || len(args) == 1 && isNumber(args[0]) {
		args = append([]string{"start"}, args...)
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
	if !wa.Main.Config.CallBridge.Enabled || !wa.Main.Config.CallBridge.GroupCalls.Enabled || wa.Main.callGroups == nil {
		ce.Reply("Group calls are disabled by the administrator.")
		return
	}
	switch cmd := strings.ToLower(strings.Join(args, " ")); {
	case cmd == "ring off":
		if wa.setGroupRing(ce.Ctx, group, false) != nil {
			ce.Reply("Could not save the change.")
			return
		}
		ce.Reply("Calls in this group no longer ring in Matrix for %s.", groupCallAccount(ce, login))
	case cmd == "ring on":
		if _, problem := groupMembers(ce.Ctx, wa, group); problem != "" {
			ce.Reply(problem)
			return
		}
		if wa.setGroupRing(ce.Ctx, group, true) != nil {
			ce.Reply("Could not save the change.")
			return
		}
		ce.Reply("Calls in this group will ring in Matrix for %s, if WhatsApp invites this linked device. Not answering never declines the call for the others.%s",
			groupCallAccount(ce, login), wa.groupCallCaveat(ce))
	case cmd == "show":
		ce.Reply("%s", wa.groupCallStatus(ce, group))
	case cmd == "start" || strings.HasPrefix(cmd, "start "):
		r := wa.calls.active.Load()
		if r == nil || r.groups == nil || !r.loggedIn() {
			ce.Reply("Call bridge must be active and connected for this login.")
			return
		}
		members, problem := groupMembers(ce.Ctx, wa, group)
		if problem == "" {
			problem = checkGroupStart(len(members), r.cfg.GroupCalls.ConfirmAbove, args[1:])
		}
		if problem != "" {
			ce.Reply(problem)
			return
		}
		if !r.launch(group.String(), nil, members) {
			ce.Reply("This login is busy or disconnected.")
			return
		}
		logGroupStart(&r.log, len(members))
		ce.Reply("Join the Matrix call to ring the %d other people in this group.", len(members))
	default:
		ce.Reply(groupCallUsage)
	}
}

func isNumber(s string) bool {
	_, err := strconv.Atoi(s)
	return err == nil
}

// A variable so that tests can stand in for WhatsApp.
var groupMembers = func(ctx context.Context, wa *WhatsAppClient, group types.JID) (members []string, problem string) {
	cli := wa.Client
	if cli == nil || !cli.IsLoggedIn() {
		return nil, "This login is not connected."
	}
	info, err := cli.GetGroupInfo(ctx, group)
	if err != nil || info == nil {
		return nil, "Could not get the group's members from WhatsApp."
	}
	if info.IsParent {
		return nil, "A community can't be called. Use one of its groups."
	}
	members, ok := groupCallMembers(info, cli.Store.GetLID(), cli.Store.GetJID())
	if !ok {
		return nil, "This login is not in the group."
	}
	return members, ""
}

func (wa *WhatsAppClient) setGroupRing(ctx context.Context, group types.JID, on bool) error {
	// Same lock as attaching, so a run can't load the old settings meanwhile.
	wa.calls.mu.Lock()
	defer wa.calls.mu.Unlock()
	if err := wa.Main.callGroups.set(ctx, wa.UserLogin.ID, group, on); err != nil {
		return err
	}
	if r := wa.calls.active.Load(); r != nil {
		r.groups.want(group, on)
	}
	return nil
}

func (wa *WhatsAppClient) groupCallCaveat(ce *commands.Event) string {
	if wa.calls.active.Load() != nil {
		return ""
	}
	return " Call bridge for this login is " + wa.callStatus(ce) + ", so nothing rings yet."
}

func (wa *WhatsAppClient) groupCallStatus(ce *commands.Event, group types.JID) string {
	wanted, err := wa.Main.callGroups.wanted(ce.Ctx, wa.UserLogin.ID)
	if err != nil {
		return "Could not read the settings."
	}
	status := fmt.Sprintf("Calls in this group ring in Matrix for %s: %s.%s", groupCallAccount(ce, wa.UserLogin), onOff(wanted[group]), wa.groupCallCaveat(ce))
	r := wa.calls.active.Load()
	if r == nil {
		return status
	}
	people, inCall := r.groups.participants(group)
	if !inCall {
		return status
	}
	// Others may read this room, so numbers are not shown.
	var names []string
	connected, unnamed := 0, 0
	for _, p := range people {
		if !p.Connected {
			continue
		}
		connected++
		lid, _ := types.ParseJID(p.ID)
		pn, _ := types.ParseJID(p.PhoneJID)
		if name := wa.callerDisplayName(ce.Ctx, pn, lid); name != "" {
			names = append(names, name)
		} else {
			unnamed++
		}
	}
	if unnamed > 0 {
		names = append(names, fmt.Sprintf("%d without a contact name", unnamed))
	}
	status += fmt.Sprintf("\n\nIn a bridged call now with %d connected", connected)
	if len(names) > 0 {
		status += ": " + strings.Join(names, ", ")
	}
	return status + "."
}
