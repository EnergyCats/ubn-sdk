package ubn

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeMajor struct {
	mu    sync.Mutex
	level int
	plain bool // answers without the major block
	ids   map[string]bool
	seq   int64
	calls []string
	puts  [][]map[string]any
	hb    map[string]any
}

func (f *fakeMajor) block() map[string]any {
	return map[string]any{"level": f.level, "state": "active", "count": len(f.ids), "sequence": f.seq, "cap": 100000}
}

func (f *fakeMajor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, r.Method+" "+r.URL.Path)
	out := map[string]any{"ok": true}
	switch {
	case r.URL.Path == "/presence/major/status":
		if f.level > 0 {
			out["level"], out["state"], out["count"], out["sequence"] = f.level, "active", len(f.ids), f.seq
			out["caps"] = map[string]any{"chats": 100000}
		} else {
			out["level"] = 0
		}
	case r.URL.Path == "/presence/major/heartbeat":
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &f.hb)
		out["state"], out["sequence"], out["count"] = "active", f.seq, len(f.ids)
	case r.Method == "PUT":
		var b struct {
			Chats []map[string]any `json:"chats"`
		}
		d, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(d, &b)
		f.puts = append(f.puts, b.Chats)
		for _, c := range b.Chats {
			id := c["chatId"].(string)
			if c["mode"] == "roster" && !f.ids[id] {
				f.ids[id] = true
				f.seq++
			}
		}
		out["updated"] = len(b.Chats)
		if f.level > 0 && !f.plain {
			out["major"] = f.block()
		}
	case r.Method == "DELETE":
		for _, id := range strings.Split(r.URL.Query().Get("chatIds"), ",") {
			if f.ids[id] {
				delete(f.ids, id)
				f.seq++
			}
		}
		out["removed"] = 1
		if f.level > 0 && !f.plain {
			out["major"] = f.block()
		}
	}
	_ = json.NewEncoder(w).Encode(out)
}

func newMajor(t *testing.T, level int) (*Client, *fakeMajor) {
	t.Helper()
	f := &fakeMajor{level: level, ids: map[string]bool{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	rosterPause = 0
	t.Cleanup(func() { rosterPause = 1500 * time.Millisecond })
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off", WritePerSec: 100000, ReadPerSec: 100000})
	return c, f
}

func TestSyncNonMajorNoop(t *testing.T) {
	c, f := newMajor(t, 0)
	r, err := c.SyncAllChats(context.Background(), []RosterChat{{ChatID: -1}, {ChatID: -2}})
	if err != nil || r.Level != 0 || r.Count != 0 || r.Sequence != 0 {
		t.Fatalf("%+v %v", r, err)
	}
	if len(f.calls) != 1 || f.calls[0] != "GET /presence/major/status" {
		t.Fatalf("calls %v", f.calls)
	}
	if c.MajorInfo() != nil {
		t.Fatal("MajorInfo must be nil")
	}
	_, _ = c.SyncAllChats(context.Background(), nil)
	if len(f.calls) != 1 {
		t.Fatalf("level must be cached: %v", f.calls)
	}
}

func TestSyncChunking(t *testing.T) {
	c, f := newMajor(t, 1)
	ja := int64(1790000000000)
	chats := make([]RosterChat, 2101)
	for i := range chats {
		chats[i].ChatID = int64(-1000 - i)
	}
	chats[0].JoinedAt = &ja
	r, err := c.SyncAllChats(context.Background(), chats)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.puts) != 43 {
		t.Fatalf("puts %d", len(f.puts))
	}
	for _, p := range f.puts {
		if len(p) > 50 {
			t.Fatalf("chunk %d", len(p))
		}
	}
	e := f.puts[0][0]
	if e["chatId"] != "-1000" || e["mode"] != "roster" || e["level"].(float64) != 1 || e["joinedAt"].(float64) != 1790000000000 {
		t.Fatalf("entry %v", e)
	}
	if d, ok := e["data"].(map[string]any); !ok || len(d) != 0 {
		t.Fatalf("data must be {}: %v", e["data"])
	}
	if _, has := f.puts[0][1]["joinedAt"]; has {
		t.Fatal("joinedAt must be omitted")
	}
	if r.Count != 2101 || r.Sequence != 2101 || r.Level != 1 {
		t.Fatalf("%+v", r)
	}
	if mi := c.MajorInfo(); mi == nil || mi.Count != 2101 || mi.Cap != 100000 {
		t.Fatalf("%+v", mi)
	}
}

func TestSyncDeletesRemoved(t *testing.T) {
	c, f := newMajor(t, 1)
	ctx := context.Background()
	_, _ = c.SyncAllChats(ctx, []RosterChat{{ChatID: -1}, {ChatID: -2}, {ChatID: -3}})
	r, err := c.SyncAllChats(ctx, []RosterChat{{ChatID: -1}, {ChatID: -3}})
	if err != nil || r.Count != 2 {
		t.Fatalf("%+v %v", r, err)
	}
	found := false
	for _, x := range f.calls {
		if x == "DELETE /presence/batch" {
			found = true
		}
	}
	if !found {
		t.Fatalf("no DELETE: %v", f.calls)
	}
}

func TestMajorParsedFromPutAndDelete(t *testing.T) {
	c, f := newMajor(t, 1)
	ctx := context.Background()
	if c.MajorInfo() != nil {
		t.Fatal("unknown at start")
	}
	if _, err := c.PutPresence(ctx, []Entry{{ChatID: "-5", Level: 1, Data: map[string]any{}}}); err != nil {
		t.Fatal(err)
	}
	if mi := c.MajorInfo(); mi == nil || mi.Level != 1 {
		t.Fatalf("%+v", mi)
	}
	f.level = 2
	if err := c.DeletePresence(ctx, []string{"-5"}); err != nil {
		t.Fatal(err)
	}
	if mi := c.MajorInfo(); mi == nil || mi.Level != 2 {
		t.Fatalf("%+v", mi)
	}
	mi := c.MajorInfo()
	mi.Level = 9
	if c.MajorInfo().Level != 2 {
		t.Fatal("MajorInfo must return a copy")
	}
	f.level = 0
	_, _ = c.PutPresence(ctx, []Entry{{ChatID: "-5", Level: 1, Data: map[string]any{}}})
	if c.MajorInfo() != nil {
		t.Fatal("block absent means not a Major")
	}
}

func TestHeartbeatDigest(t *testing.T) {
	c, f := newMajor(t, 1)
	ctx := context.Background()
	if err := c.Heartbeat(ctx); err != nil || len(f.hb) != 0 {
		t.Fatalf("heartbeat before sync must be a no-op: %v", err)
	}
	_, _ = c.SyncAllChats(ctx, []RosterChat{{ChatID: -10}, {ChatID: -20}})
	if err := c.Heartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	var m uint64
	for _, id := range []string{"-10", "-20"} {
		h := sha256.Sum256([]byte("chat\n" + id))
		var v uint64
		for _, b := range h[:5] {
			v = v<<8 | uint64(b)
		}
		m = (m + v) % (1 << 52)
	}
	if f.hb["membershipDigest"] != fmt.Sprintf("2:%x", m) || f.hb["sequence"].(float64) != float64(f.seq) {
		t.Fatalf("%v", f.hb)
	}
}

func TestLivePutKeepsRosterInStep(t *testing.T) {
	c, _ := newMajor(t, 1)
	ctx := context.Background()
	_, _ = c.SyncAllChats(ctx, []RosterChat{{ChatID: -1}})
	_, _ = c.PutPresence(ctx, []Entry{{ChatID: "-2", Level: 1, Data: map[string]any{"activity": 3}}})
	c.maj.mu.Lock()
	n := len(c.maj.roster)
	c.maj.mu.Unlock()
	if n != 2 {
		t.Fatalf("roster %d", n)
	}
	_ = c.DeletePresence(ctx, []string{"-2"})
	c.maj.mu.Lock()
	n = len(c.maj.roster)
	c.maj.mu.Unlock()
	if n != 1 {
		t.Fatalf("roster %d", n)
	}
}
