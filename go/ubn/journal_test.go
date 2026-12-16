package ubn

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func presenceOK(t *testing.T, puts *atomic.Int32) string {
	return testServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if puts != nil && r.Method == "PUT" {
			puts.Add(1)
		}
		okJSON(w, `{"ok":true,"updated":1,"failed":[]}`)
	}).URL
}

func netAt(url, file string) *Network {
	return NewNetwork(NetworkOptions{Level: 2, FlushEvery: time.Hour, SaveEvery: -1, Options: Options{APIKey: "k", BaseURL: url, Persist: file, RetryQueue: time.Hour}})
}

func lineCount(t *testing.T, file string) int {
	raw, err := os.ReadFile(file)
	if err != nil {
		return 0
	}
	return bytes.Count(raw, []byte{'\n'})
}

// Only the changed chat goes to disk. After a restart the state is complete and nothing is sent again.
func TestJournalWritesOnlyChangedChats(t *testing.T) {
	var puts atomic.Int32
	url := presenceOK(t, &puts)
	file := filepath.Join(t.TempDir(), "state.json")
	jf := journalName(file)
	if filepath.Base(jf) != "state.chats.jsonl" {
		t.Fatalf("journal name %q", jf)
	}
	ctx := context.Background()
	n := netAt(url, file)
	for i := int64(1); i <= 3; i++ {
		n.Seen(-1000-i, "supergroup", 5)
		n.Seen(-1000-i, "supergroup", 6)
	}
	n.Flush(ctx)
	if got := lineCount(t, jf); got != 3 {
		t.Fatalf("want 3 journal lines, got %d", got)
	}
	n.Seen(-1001, "supergroup", 7) // one chat of three changed
	n.Flush(ctx)
	if got := lineCount(t, jf); got != 4 {
		t.Fatalf("want 4 journal lines, got %d", got)
	}
	raw, _ := os.ReadFile(jf)
	last := bytes.Split(bytes.TrimSpace(raw), []byte{'\n'})[3]
	if !bytes.Contains(last, []byte(`"id":-1001,`)) || !bytes.HasSuffix(last, []byte(`"u":[7]}`)) {
		t.Fatalf("delta line must carry only the new user: %s", last)
	}
	if _, err := os.Stat(file); err == nil {
		t.Fatal("main file must not be written while the queue and the cache are untouched")
	}
	sent := puts.Load()
	// a "crash": we do not call Stop and read what is on disk
	n2 := netAt(url, file)
	st, ok := n2.Chat(-1001, "").Stats()
	if !ok || st.EventsToday != 3 || st.UsersToday != 3 || st.RecentEvents != 3 {
		t.Fatalf("state not restored: %+v %v", st, ok)
	}
	if st, _ := n2.Chat(-1002, "").Stats(); st.EventsToday != 2 || st.UsersToday != 2 {
		t.Fatalf("state not restored: %+v", st)
	}
	n2.Flush(ctx)
	if puts.Load() != sent {
		t.Fatal("restored chats were announced again though nothing changed")
	}
	n2.Seen(-1003, "supergroup", 9)
	n2.Stop() // compaction: exactly one line per chat, with the full user list
	if got := lineCount(t, jf); got != 3 {
		t.Fatalf("after Stop want 3 lines, got %d", got)
	}
	n3 := netAt(url, file)
	defer n3.Stop()
	if st, _ := n3.Chat(-1003, "").Stats(); st.EventsToday != 3 || st.UsersToday != 3 {
		t.Fatalf("state after compaction: %+v", st)
	}
	if st, _ := n3.Chat(-1001, "").Stats(); st.UsersToday != 3 {
		t.Fatalf("users lost in compaction: %+v", st)
	}
}

// A truncated last line (a crash during a write) does not break startup and gets removed.
func TestJournalTornLastLine(t *testing.T) {
	url := presenceOK(t, nil)
	file := filepath.Join(t.TempDir(), "state.json")
	jf := journalName(file)
	n := netAt(url, file)
	n.Seen(-1001, "supergroup", 5)
	n.Seen(-1002, "supergroup", 5)
	n.Flush(context.Background())
	f, _ := os.OpenFile(jf, os.O_WRONLY|os.O_APPEND, 0o600)
	_, _ = f.WriteString(`{"id":-1002,"le":17000,"ls":1,"la":5,"lt":420,"d":1,"e":99,"m":[2874`)
	_ = f.Close()
	n2 := netAt(url, file)
	if st, ok := n2.Chat(-1002, "").Stats(); !ok || st.EventsToday != 1 {
		t.Fatalf("torn line must be ignored: %+v %v", st, ok)
	}
	if _, ok := n2.Chat(-1001, "").Stats(); !ok {
		t.Fatal("chat before the torn line lost")
	}
	raw, _ := os.ReadFile(jf)
	if !bytes.HasSuffix(raw, []byte("}\n")) || lineCount(t, jf) != 2 {
		t.Fatalf("journal must be rewritten clean at start: %q", raw)
	}
	// junk in the middle of the file is skipped too
	_ = os.WriteFile(jf, append([]byte("garbage\n\x00\x01\n{\"id\":\"x\"}\n[1]\n"), raw...), 0o600)
	n3 := netAt(url, file)
	if _, ok := n3.Chat(-1001, "").Stats(); !ok {
		t.Fatal("garbage lines broke the start")
	}
}

// Left and a "forgotten" chat leave a delete line in the journal, so the chat does not come back after a restart.
func TestJournalDelete(t *testing.T) {
	url := presenceOK(t, nil)
	file := filepath.Join(t.TempDir(), "state.json")
	n := netAt(url, file)
	n.Seen(-1001, "supergroup", 5)
	n.Seen(-1002, "supergroup", 5)
	n.Seen(-1003, "supergroup", 5)
	n.Flush(context.Background())
	n.Left(-1001)
	n.mu.Lock()
	n.chats[-1002].lastEventAt -= 8 * 86400 // silence longer than ForgetAfter
	n.mu.Unlock()
	n.Flush(context.Background())
	n2 := netAt(url, file)
	if _, ok := n2.Chat(-1001, "").Stats(); ok {
		t.Fatal("chat the bot left came back after restart")
	}
	if _, ok := n2.Chat(-1002, "").Stats(); ok {
		t.Fatal("forgotten chat came back after restart")
	}
	if _, ok := n2.Chat(-1003, "").Stats(); !ok {
		t.Fatal("live chat lost")
	}
}

// The journal does not grow without bound: when it is several times larger than the live state, it is rewritten.
func TestJournalCompactsItself(t *testing.T) {
	url := presenceOK(t, nil)
	file := filepath.Join(t.TempDir(), "state.json")
	jf := journalName(file)
	n := NewNetwork(NetworkOptions{Level: 2, FlushEvery: time.Hour, SaveEvery: -1, Options: Options{APIKey: "k", BaseURL: url, Persist: file, RetryQueue: time.Hour, WritePerSec: 1e6}})
	ids := make([]int64, 200)
	for i := range ids {
		ids[i] = int64(-5000 - i)
	}
	var maxSize int64
	for round := 0; round < 300; round++ {
		for _, id := range ids {
			n.Seen(id, "supergroup", int64(round))
		}
		benchMarkDue(n, ids)
		n.Flush(context.Background())
		if st, err := os.Stat(jf); err == nil && st.Size() > maxSize {
			maxSize = st.Size()
		}
	}
	n.mu.Lock()
	buf := []byte{}
	for id, s := range n.chats {
		buf = appendChatLine(buf, id, s, time.Now().Unix()/60, true)
	}
	n.mu.Unlock()
	limit := int64(4*len(buf) + 256<<10 + 64<<10)
	if maxSize > limit {
		t.Fatalf("journal grew to %d bytes, live state is %d", maxSize, len(buf))
	}
	n2 := netAt(url, file)
	if st, _ := n2.Chat(-5000, "").Stats(); st.UsersToday != 299 || st.EventsToday != 300 { // userID 0 is not counted
		t.Fatalf("state after many rounds: %+v", st)
	}
}

// The old format (all chats as one value in the main file) is read and migrated once.
func TestLegacyStateMigrates(t *testing.T) {
	url := presenceOK(t, nil)
	file := filepath.Join(t.TempDir(), ".ubn-cache.json")
	now := time.Now().Unix()
	old := `{"v":1,"cache":{` +
		`"/presence/batch?chatIds=-1001":{"at":` + strconv.FormatInt(now, 10) + `,"body":{"ok":true,"chats":{}}},` +
		`"/storage/fresh":{"at":` + strconv.FormatInt(now, 10) + `,"body":{"ok":true,"value":"f"}},` +
		`"/storage/stale":{"at":1,"body":{"ok":true,"value":"s"}}},` +
		`"outbox":{"PUT /storage/q":{"method":"PUT","path":"/storage/q","body":{"value":"1"},"at":5}},` +
		`"extra":{"inbox:after":17,"net:chats":{"-1001":{"minutes":{"` + strconv.FormatInt(now/60, 10) + `":3,"` + strconv.FormatInt(now/60-30, 10) + `":9},` +
		`"day":` + strconv.FormatInt(now/86400, 10) + `,"eventsToday":7,"users":{"5":true,"6":true},"lastEventAt":` + strconv.FormatInt(now, 10) +
		`,"lastSentAt":` + strconv.FormatInt(now, 10) + `,"lastSentActivity":10,"lastSentTtl":420},"bogus":{"day":1},"-1002":null}}}`
	if err := os.WriteFile(file, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	n := NewNetwork(NetworkOptions{Level: 2, FlushEvery: time.Hour, Options: Options{APIKey: "k", BaseURL: deadURL, Persist: file, RetryQueue: time.Hour, MaxRetries: -1}})
	st, ok := n.Chat(-1001, "").Stats()
	if !ok || st.EventsToday != 7 || st.UsersToday != 2 || st.RecentEvents != 3 || st.Activity != 10 {
		t.Fatalf("legacy chat not restored: %+v %v", st, ok)
	}
	if n.Client.inboxAfter() != 17 || n.Client.Pending() != 1 {
		t.Fatalf("inbox position or queue lost: %d %d", n.Client.inboxAfter(), n.Client.Pending())
	}
	if v, err := n.Client.GetKey(context.Background(), "fresh"); err != nil || v != "f" {
		t.Fatalf("fresh cached answer must serve offline: %q %v", v, err)
	}
	if _, err := n.Client.GetKey(context.Background(), "stale"); !IsOffline(err) {
		t.Fatalf("stale cached answer must not be served: %v", err)
	}
	raw, _ := os.ReadFile(file)
	for _, gone := range []string{"net:chats", "/presence/", "/storage/stale"} {
		if strings.Contains(string(raw), gone) {
			t.Fatalf("%s must leave the main file after migration: %s", gone, raw)
		}
	}
	if !strings.Contains(string(raw), `"inbox:after":17`) || !strings.Contains(string(raw), "/storage/q") {
		t.Fatalf("main file lost data: %s", raw)
	}
	if lineCount(t, journalName(file)) != 1 {
		t.Fatal("journal not created by migration")
	}
	if runtime.GOOS != "windows" {
		for _, f := range []string{file, journalName(file)} {
			if fi, _ := os.Stat(f); fi.Mode().Perm() != 0o600 {
				t.Fatalf("%s has mode %v, want 0600", f, fi.Mode().Perm())
			}
		}
	}
	n2 := NewNetwork(NetworkOptions{Level: 2, FlushEvery: time.Hour, Options: Options{APIKey: "k", BaseURL: url, Persist: file, RetryQueue: time.Hour}})
	if st, _ := n2.Chat(-1001, "").Stats(); st.EventsToday != 7 || st.UsersToday != 2 {
		t.Fatalf("after migration: %+v", st)
	}
	n2.Reset()
	if _, err := os.Stat(journalName(file)); err == nil {
		t.Fatal("Reset must remove the journal")
	}
	n3 := netAt(url, file)
	if _, ok := n3.Chat(-1001, "").Stats(); ok || n3.Client.Pending() != 0 {
		t.Fatal("Reset left state behind")
	}
}

// Neighbor responses are served offline, but only from memory. A corrupted main file is set aside as .bad.
func TestPresenceAnswersStayInMemory(t *testing.T) {
	var down atomic.Bool
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(503)
			return
		}
		okJSON(w, `{"ok":true,"value":"v","chats":{"-1001":[{"agentPublicId":"agent_b","level":1,"data":{}}]}}`)
	})
	file := filepath.Join(t.TempDir(), "s.json")
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: file, MaxRetries: -1, RetryQueue: time.Hour})
	ctx := context.Background()
	if _, err := c.GetPresence(ctx, []string{"-1001"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetKey(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	down.Store(true)
	if got, err := c.GetPresence(ctx, []string{"-1001"}); err != nil || len(got["-1001"]) != 1 {
		t.Fatalf("offline neighbours: %v %v", got, err)
	}
	c.Close()
	raw, _ := os.ReadFile(file)
	if strings.Contains(string(raw), "presence") || !strings.Contains(string(raw), "/storage/x") {
		t.Fatalf("main file: %s", raw)
	}
	var st state
	if json.Unmarshal(raw, &st) != nil || st.V != 1 {
		t.Fatalf("main file format changed: %s", raw)
	}
	_ = os.WriteFile(file, []byte(`{"v":1,"cache":{"/sto`), 0o600)
	c2 := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: file, RetryQueue: time.Hour})
	defer c2.Close()
	if bad, err := os.ReadFile(file + ".bad"); err != nil || string(bad) != `{"v":1,"cache":{"/sto` {
		t.Fatalf("damaged file must be kept as .bad: %q %v", bad, err)
	}
}

// The read cache alone rewrites the file at most once every 5 minutes, while the queue does so immediately.
func TestCacheAloneDoesNotRewriteFile(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) { okJSON(w, `{"ok":true,"value":"v"}`) })
	file := filepath.Join(t.TempDir(), "s.json")
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: file, RetryQueue: time.Hour})
	_, _ = c.GetKey(context.Background(), "x")
	c.save(false)
	if _, err := os.Stat(file); err == nil {
		t.Fatal("cache-only change was written at once")
	}
	c.mu.Lock()
	c.lastSave = time.Now().Add(-cacheSaveEvery)
	c.mu.Unlock()
	c.save(false)
	if _, err := os.Stat(file); err != nil {
		t.Fatal("cache was not written after the delay")
	}
	entries, _ := os.ReadDir(filepath.Dir(file))
	if len(entries) != 1 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}

// Memory limits: the read cache and the neighbors cache do not grow without bound.
func TestCachesAreBounded(t *testing.T) {
	c := New(Options{Persist: "memory"})
	defer c.Close()
	c.mu.Lock()
	for i := 0; i < maxCache+500; i++ {
		c.cachePutLocked("/storage/"+strconv.Itoa(i), []byte(`{}`))
		c.cachePutLocked("/presence/batch?chatIds="+strconv.Itoa(i), []byte(`{}`))
	}
	big := make([]byte, 20<<20)
	c.cachePutLocked("/storage/big1", big)
	c.cachePutLocked("/storage/big2", big)
	nc, nm, size := len(c.st.Cache), len(c.mem), c.cacheBytes
	c.mu.Unlock()
	if nc > maxCache || nm > maxCache || size > maxCacheBytes {
		t.Fatalf("cache: %d entries, %d in memory, %d bytes", nc, nm, size)
	}
}

func TestAppendNumIsValidJSON(t *testing.T) {
	for _, f := range []float64{0, 1, -1, 3.5, 1e15, 1e21, 1e-7, 123456789.125, -0.000001, 1e300} {
		var back float64
		if b := appendNum(nil, f); json.Unmarshal(b, &back) != nil || back != f {
			t.Fatalf("%v → %s → %v", f, b, back)
		}
	}
}
