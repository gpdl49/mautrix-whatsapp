package connector

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// The bridge is built against our hypermeow copy, but go.mod still names the
// whatsmeow commit upstream tested with. If an upstream merge moves that pin,
// this fails until third_party/sync-hypermeow.sh has merged the same commit.
func TestHypermeowMatchesWhatsmeowPin(t *testing.T) {
	gomod, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	lock, err := os.ReadFile("../../third_party/hypermeow.lock")
	if err != nil {
		t.Fatal(err)
	}
	pin := regexp.MustCompile(`(?m)^\s*go\.mau\.fi/whatsmeow v[0-9.]+-(?:0\.)?\d{14}-([0-9a-f]{12})$`).FindSubmatch(gomod)
	if pin == nil {
		t.Fatal("no whatsmeow pseudo-version in go.mod")
	}
	if !strings.Contains(string(lock), "WHATSMEOW="+string(pin[1])) {
		t.Fatalf("go.mod pins whatsmeow %s, which third_party/hypermeow does not contain. See third_party/HYPERMEOW.md. Lock file:\n%s", pin[1], lock)
	}
}

// HD photos arrive as a second message wrapped in associatedChildMessage, and
// the bridge turns them into an edit. That needs the wrapper to survive
// UnwrapRaw, as it does in whatsmeow.
func TestHypermeowKeepsHDReplacements(t *testing.T) {
	parent := &waCommon.MessageKey{ID: proto.String("PARENT")}
	evt := (&events.Message{RawMessage: &waE2E.Message{
		AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{URL: proto.String("hd")},
		}},
		MessageContextInfo: &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{
			AssociationType:  waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD.Enum(),
			ParentMessageKey: parent,
		}},
	}}).UnwrapRaw()
	edit, _ := makeHDMediaReplacementEdit(evt.Message, parent)
	if edit.GetEditedMessage().GetImageMessage().GetURL() != "hd" {
		t.Fatal("the HD image was lost before the bridge could bridge it")
	}
}
