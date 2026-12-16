package ubn

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Audit tests from 21.11.2026. Each one failed (or hung) on the code before the fix.

func testServer(t *testing.T, h http.HandlerFunc) *httptest.Server {
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s
}

func okJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, body)
}

const deadURL = "http://127.0.0.1:1/net"

// Close with an undelivered queue must not drop entries.
func TestDrainKeepsJobsWhenCancelled(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		select { // the server hangs until the client gives up
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	})
	file := filepath.Join(t.TempDir(), "s.json")
	off := New(Options{APIKey: "k", BaseURL: deadURL, Persist: file, MaxRetries: -1, RetryQueue: time.Hour})
	for _, k := range []string{"a", "b", "c"} {
		if err := off.SetKey(context.Background(), k, "v", ""); err != nil {
			t.Fatal(err)
		}
	}
	off.Close()
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: file, MaxRetries: -1, RetryQueue: time.Hour})
	if c.Pending() != 3 {
		t.Fatalf("queue not restored: %d", c.Pending())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if left := c.DrainQueue(ctx); left != 3 {
		t.Fatalf("cancelled drain dropped queued writes: %d left of 3", left)
	}
}

// A 429 after all retries is no reason to drop the entry from the queue either.
func TestDrainKeepsJobsOn429(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(429)
		okJSON(w, `{"ok":false,"error":"rate_limited","details":{"retryAfterSec":0.01}}`)
	})
	file := filepath.Join(t.TempDir(), "s.json")
	off := New(Options{APIKey: "k", BaseURL: deadURL, Persist: file, MaxRetries: -1, RetryQueue: time.Hour})
	_ = off.SetKey(context.Background(), "a", "v", "")
	off.Close()
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: file, MaxRetries: -1, RetryQueue: time.Hour})
	defer c.Close()
	if left := c.DrainQueue(context.Background()); left != 1 {
		t.Fatalf("429 dropped a queued write: %d left", left)
	}
}

// The wait after a 429 and between retries must respect ctx, and the server cannot put us to sleep for hours.
func TestRetryWaitsRespectContext(t *testing.T) {
	for name, h := range map[string]http.HandlerFunc{
		"429": func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(429)
			okJSON(w, `{"ok":false,"error":"rate_limited","details":{"retryAfterSec":100000}}`)
		},
		"503": func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) },
	} {
		srv := testServer(t, h)
		c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off", MaxRetries: 8})
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		done := make(chan error, 1)
		go func() { _, err := c.GetKey(ctx, "x"); done <- err }()
		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("%s: expected an error", name)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: request ignores context while waiting to retry", name)
		}
		cancel()
	}
}

// A 429 without our JSON (nginx, Cloudflare) is retried too, honoring Retry-After.
func TestRetryPlain429(t *testing.T) {
	var hits atomic.Int32
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.Header().Set("Retry-After", "0.05")
			w.WriteHeader(429)
			_, _ = io.WriteString(w, "<html>Too Many Requests</html>")
			return
		}
		okJSON(w, `{"ok":true,"value":"v"}`)
	})
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off"})
	if v, err := c.GetKey(context.Background(), "x"); err != nil || v != "v" {
		t.Fatalf("plain 429 must be retried: %q %v", v, err)
	}
}

// A 200 response that is not JSON must not break state saving (the queue) for good.
func TestNonJSONAnswerDoesNotBreakSave(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "<html>hi</html>") })
	file := filepath.Join(t.TempDir(), "s.json")
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: file, RetryQueue: time.Hour, MaxRetries: -1})
	_, _ = c.Request(context.Background(), "GET", "/storage/x", nil, nil, true)
	c.mu.Lock()
	c.st.Outbox["PUT /storage/y"] = job{Method: "PUT", Path: "/storage/y", Body: json.RawMessage(`{"value":"1"}`), At: 1}
	c.dirty = true
	c.mu.Unlock()
	srv.Close()
	c.Close()
	raw, err := os.ReadFile(file)
	if err != nil || !strings.Contains(string(raw), "/storage/y") {
		t.Fatalf("state was not saved after a non-JSON answer: %v %q", err, raw)
	}
}

// A response over 4 MB is an error, not a silently truncated "success".
func TestHugeAnswerIsAnError(t *testing.T) {
	big := strings.Repeat("a", 5<<20)
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) { okJSON(w, `{"ok":true,"value":"`+big+`"}`) })
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off"})
	_, err := c.Request(context.Background(), "GET", "/storage/x", nil, nil, true)
	var e *Error
	if !asError(err, &e) || e.Code != "response_too_large" {
		t.Fatalf("expected response_too_large, got %v", err)
	}
}

// A malformed BaseURL returns an error and does not panic on nil.
func TestBadBaseURLDoesNotPanic(t *testing.T) {
	c := New(Options{APIKey: "k", BaseURL: "http://bad host\x7f", Persist: "off"})
	if _, err := c.GetKey(context.Background(), "x"); err == nil {
		t.Fatal("expected an error")
	}
}

// NaN as the rate must not block all requests forever.
func TestNaNRateFallsBackToDefault(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) { okJSON(w, `{"ok":true,"value":"v"}`) })
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off", ReadPerSec: math.NaN()})
	done := make(chan struct{})
	go func() { _, _ = c.GetKey(context.Background(), "x"); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("request hangs with ReadPerSec = NaN")
	}
}

// A request without a body (DELETE) that sat in the queue file must go out without a body, with no "null".
func TestQueuedDeleteHasNoBodyAfterRestart(t *testing.T) {
	var body atomic.Value
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		body.Store(r.Method + ":" + string(b) + ":" + r.Header.Get("Content-Type"))
		okJSON(w, `{"ok":true}`)
	})
	file := filepath.Join(t.TempDir(), "s.json")
	off := New(Options{APIKey: "k", BaseURL: deadURL, Persist: file, MaxRetries: -1, RetryQueue: time.Hour})
	if err := off.DeleteKey(context.Background(), "a"); err != nil {
		t.Fatal(err)
	}
	off.Close()
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: file, RetryQueue: time.Hour})
	defer c.Close()
	if c.DrainQueue(context.Background()) != 0 {
		t.Fatal("not drained")
	}
	if got := body.Load(); got != "DELETE::" {
		t.Fatalf("queued DELETE was sent as %q", got)
	}
}

// Data() is called without the internal lock, so it may use the network.
func TestDataCallbackMayUseNetwork(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) { okJSON(w, `{"ok":true,"updated":1,"failed":[]}`) })
	var n *Network
	n = NewNetwork(NetworkOptions{Level: 3, FlushEvery: time.Hour, Options: Options{APIKey: "k", BaseURL: srv.URL, Persist: "memory"},
		Data: func(st Stats) map[string]any {
			s, _ := n.Chat(-1001, "").Stats()
			return map[string]any{"seen": s.EventsToday}
		}})
	n.Seen(-1001, "supergroup", 5)
	done := make(chan struct{})
	go func() { n.Flush(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Flush deadlocks when Data() calls back into the network")
	}
}

// NaN/Inf in Track must not corrupt the counters or the request body.
func TestTrackIgnoresNaN(t *testing.T) {
	var got atomic.Value
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.Store(string(b))
		okJSON(w, `{"ok":true,"updated":1,"failed":[]}`)
	})
	n := NewNetwork(NetworkOptions{Level: 2, FlushEvery: time.Hour, Options: Options{APIKey: "k", BaseURL: srv.URL, Persist: "memory"}})
	n.Seen(-1001, "supergroup", 5)
	n.Chat(-1001, "").Track(math.NaN())
	n.Chat(-1001, "").Track(math.Inf(1))
	n.Flush(context.Background())
	body, _ := got.Load().(string)
	var parsed struct {
		Chats []Entry `json:"chats"`
	}
	if json.Unmarshal([]byte(body), &parsed) != nil || len(parsed.Chats) != 1 || parsed.Chats[0].Data["eventsToday"] != 1.0 {
		t.Fatalf("bad body after Track(NaN): %q", body)
	}
}

// The announce body is unchanged: the same fields and values as before the audit.
func TestFlushBodyShape(t *testing.T) {
	var got atomic.Value
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.Store(r.Method + " " + r.URL.Path + " " + r.Header.Get("Authorization") + " " + string(b))
		okJSON(w, `{"ok":true,"updated":1,"failed":[]}`)
	})
	n := NewNetwork(NetworkOptions{Level: 2, Capability: `ga"me`, FlushEvery: time.Hour, Options: Options{APIKey: "key1", BaseURL: srv.URL, Persist: "memory"}})
	n.Seen(-1001234, "supergroup", 5)
	n.Seen(-1001234, "supergroup", 6)
	n.Seen(-1001234, "private", 7)
	n.Seen(42, "private", 7)
	n.Chat(-1001234, "").Track(1.5)
	n.Flush(context.Background())
	want := `PUT /presence/batch Bearer key1 {"chats":[{"chatId":"-1001234","level":2,"data":{"activity":11,"eventsToday":3.5,"installed":true,"usersToday":2},"capability":"ga\"me","ttlSec":420}]}`
	if got.Load() != want {
		t.Fatalf("body changed:\n got %v\nwant %v", got.Load(), want)
	}
	got.Store("")
	n.Flush(context.Background()) // the same thing is not sent a second time
	if got.Load() != "" {
		t.Fatalf("unchanged chat was sent again: %v", got.Load())
	}
}

// Several concurrent Neighbors calls for one chat make a single request to the server.
func TestNeighborsSingleRequest(t *testing.T) {
	var hits atomic.Int32
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(100 * time.Millisecond)
		okJSON(w, `{"ok":true,"chats":{"-1001":[{"agentPublicId":"agent_b","level":1,"data":{}}]}}`)
	})
	n := NewNetwork(NetworkOptions{FlushEvery: time.Hour, Options: Options{APIKey: "k", BaseURL: srv.URL, Persist: "memory"}})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !n.Chat(-1001, "").Has(context.Background(), "agent_b") {
				t.Error("neighbour not found")
			}
		}()
	}
	wg.Wait()
	if hits.Load() != 1 {
		t.Fatalf("expected 1 request, got %d", hits.Load())
	}
}

// A cancelled neighbors request is not cached as "no neighbors".
func TestNeighborsCancelledIsNotCached(t *testing.T) {
	var slow atomic.Bool
	slow.Store(true)
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		if slow.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		}
		okJSON(w, `{"ok":true,"chats":{"-1001":[{"agentPublicId":"agent_b","level":1,"data":{}}]}}`)
	})
	var errs atomic.Int32
	n := NewNetwork(NetworkOptions{FlushEvery: time.Hour, OnError: func(error) { errs.Add(1) },
		Options: Options{APIKey: "k", BaseURL: srv.URL, Persist: "memory", MaxRetries: -1}})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	n.Chat(-1001, "").Neighbors(ctx)
	cancel()
	slow.Store(false)
	if len(n.Chat(-1001, "").Neighbors(context.Background())) != 1 {
		t.Fatal("a cancelled request was cached as an empty answer")
	}
	if errs.Load() != 0 {
		t.Fatal("cancellation reported as an error")
	}
}

// Everything together under -race: updates, sends, neighbors, leaving chats, Reset, saving.
func TestRaceEverything(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		okJSON(w, `{"ok":true,"updated":1,"failed":[],"chats":{},"value":"v"}`)
	})
	n := NewNetwork(NetworkOptions{Level: 2, FlushEvery: 5 * time.Millisecond, NeighborCache: time.Millisecond,
		Options: Options{APIKey: "k", BaseURL: srv.URL, Persist: filepath.Join(t.TempDir(), "s.json"), ReadPerSec: 1e6, WritePerSec: 1e6, RetryQueue: 5 * time.Millisecond}})
	ctx := context.Background()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				id := int64(-1000 - i%20)
				n.Seen(id, "supergroup", int64(g*1000+i))
				switch i % 25 {
				case 3:
					n.Chat(id, "").Neighbors(ctx)
				case 7:
					n.Left(id)
				case 11:
					n.Flush(ctx)
				case 13:
					n.Chat(id, "").Stats()
				case 17:
					_, _ = n.Client.GetKey(ctx, "k")
					_ = n.Client.SetKey(ctx, "k", "v", "")
				case 19:
					if g == 0 && i%100 == 19 {
						n.Reset()
					}
				case 21:
					n.Client.Pending()
					n.Client.DrainQueue(ctx)
				}
			}
		}(g)
	}
	wg.Wait()
	n.Stop()
}

// Stop/Close leave no goroutines or tickers behind.
func TestStopLeavesNoGoroutines(t *testing.T) {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) { okJSON(w, `{"ok":true,"updated":1,"failed":[]}`) })
	http.DefaultClient.CloseIdleConnections()
	time.Sleep(50 * time.Millisecond)
	before := runtime.NumGoroutine()
	tr := &http.Transport{}
	for i := 0; i < 10; i++ {
		n := NewNetwork(NetworkOptions{Options: Options{APIKey: "k", BaseURL: srv.URL, Persist: filepath.Join(t.TempDir(), "s.json"), HTTP: &http.Client{Transport: tr}}})
		n.Seen(-1001, "supergroup", 1)
		n.Stop()
	}
	tr.CloseIdleConnections()
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > before+1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if now := runtime.NumGoroutine(); now > before+1 {
		t.Fatalf("goroutines leaked: %d before, %d after", before, now)
	}
}
