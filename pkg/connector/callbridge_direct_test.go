package connector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"maunium.net/go/mautrix"
)

func TestCallBridgeRemoveDirectChat(t *testing.T) {
	var saved map[string][]string
	writes := 0
	stored := `{"@ghost:test":["!portal:test","!call:test"],"@other:test":["!call:test"],"@friend:test":["!friend:test"]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			writes++
			if err := json.NewDecoder(r.Body).Decode(&saved); err != nil {
				t.Error(err)
			}
			fmt.Fprint(w, "{}")
			return
		}
		if stored == "" {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"errcode":"M_NOT_FOUND"}`)
			return
		}
		fmt.Fprint(w, stored)
	}))
	defer server.Close()
	user, err := mautrix.NewClient(server.URL, "@user:test", "token")
	mustCall(t, err)
	mustCall(t, removeDirectChat(t.Context(), user, "!call:test"))
	want := map[string][]string{"@ghost:test": {"!portal:test"}, "@friend:test": {"!friend:test"}}
	if writes != 1 || !reflect.DeepEqual(saved, want) {
		t.Fatal("wrong direct chats", writes, saved)
	}
	mustCall(t, removeDirectChat(t.Context(), user, "!unlisted:test"))
	stored = ""
	mustCall(t, removeDirectChat(t.Context(), user, "!call:test"))
	if writes != 1 {
		t.Fatal("wrote an unchanged list")
	}
}
