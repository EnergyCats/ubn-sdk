package ubn

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestUpdateMeSendsOpenEvents(t *testing.T) {
	var method, path string
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &body)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off"})
	if err := c.UpdateMe(context.Background(), Profile{OpenEvents: []string{"game.started", "game."}}); err != nil {
		t.Fatal(err)
	}
	if method != "PATCH" || path != "/agents/me" {
		t.Fatalf("%s %s", method, path)
	}
	oe, _ := body["openEvents"].([]any)
	if len(oe) != 2 || oe[0] != "game.started" || oe[1] != "game." {
		t.Fatalf("body %v", body)
	}
	if _, has := body["bio"]; has {
		t.Fatalf("unexpected bio %v", body)
	}
}
