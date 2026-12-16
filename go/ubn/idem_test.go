package ubn

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// A fake server "executes" the POST and loses the first response (connection drop or 502).
// A retry with the same Idempotency-Key gets the saved response, like the real UBN.
type lossy struct {
	mu    sync.Mutex
	runs  int               // how many times the request was actually executed
	keys  []string          // keys of all attempts
	saved map[string]string // key → response
	mode  string            // "drop" | "502" | "slow"
}

func (l *lossy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	k := r.Header.Get("Idempotency-Key")
	l.mu.Lock()
	l.keys = append(l.keys, k)
	if v, ok := l.saved[k]; ok && k != "" {
		l.mu.Unlock()
		w.Header().Set("Idempotent-Replayed", "true")
		w.Write([]byte(v))
		return
	}
	l.runs++
	body := `{"ok":true,"seq":42}`
	if k != "" {
		l.saved[k] = body
	}
	l.mu.Unlock()
	switch l.mode {
	case "502":
		w.WriteHeader(502)
	case "slow":
		time.Sleep(400 * time.Millisecond) // the client will time out
		w.Write([]byte(body))
	default:
		hj, _ := w.(http.Hijacker)
		c, _, _ := hj.Hijack()
		c.Close()
	}
}

func TestIdempotentRetryNoDuplicate(t *testing.T) {
	for _, mode := range []string{"drop", "502", "slow"} {
		t.Run(mode, func(t *testing.T) {
			l := &lossy{saved: map[string]string{}, mode: mode}
			srv := httptest.NewServer(l)
			defer srv.Close()
			c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off", Timeout: 150 * time.Millisecond})
			defer c.Close()
			seq, err := c.SendEvent(context.Background(), "agent_x", "t.one", nil, nil)
			if err != nil || seq != 42 {
				t.Fatalf("seq=%d err=%v", seq, err)
			}
			if l.runs != 1 {
				t.Fatalf("виконано %d разів, а мало бути 1", l.runs)
			}
			if len(l.keys) < 2 || l.keys[0] == "" || l.keys[0] != l.keys[1] {
				t.Fatalf("ключі спроб: %q", l.keys)
			}
		})
	}
}

func TestIdempotencyKeyPerCall(t *testing.T) {
	l := &lossy{saved: map[string]string{}, mode: "ok"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.keys = append(l.keys, r.Header.Get("Idempotency-Key"))
		l.mu.Unlock()
		w.Write([]byte(`{"ok":true,"seq":1}`))
	}))
	defer srv.Close()
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off"})
	defer c.Close()
	ctx := context.Background()
	c.SendEvent(ctx, "a", "t", nil, nil)
	c.SendEvent(ctx, "a", "t", nil, nil)
	c.Subscriptions(ctx) // GET has no key
	if len(l.keys) != 3 || l.keys[0] == l.keys[1] || len(l.keys[0]) != 32 || l.keys[2] != "" {
		t.Fatalf("ключі: %q", l.keys)
	}
}

func TestCallRetriesOnceWithSameKey(t *testing.T) {
	l := &lossy{saved: map[string]string{}, mode: "502"}
	srv := httptest.NewServer(l)
	defer srv.Close()
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off"})
	defer c.Close()
	if _, err := c.Call(context.Background(), "agent_x", "m", nil, 0); err != nil {
		t.Fatal(err)
	}
	if l.runs != 1 || len(l.keys) != 2 || l.keys[0] != l.keys[1] {
		t.Fatalf("runs=%d keys=%q", l.runs, l.keys)
	}
}

func TestIdempotencyInProgressIsRetried(t *testing.T) {
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if n == 1 {
			w.WriteHeader(409)
			w.Write([]byte(`{"ok":false,"error":"idempotency_in_progress","message":"..."}`))
			return
		}
		w.Write([]byte(`{"ok":true,"seq":7}`))
	}))
	defer srv.Close()
	c := New(Options{APIKey: "k", BaseURL: srv.URL, Persist: "off"})
	defer c.Close()
	seq, err := c.SendEvent(context.Background(), "a", "t", nil, nil)
	if err != nil || seq != 7 || n != 2 {
		t.Fatalf("seq=%d err=%v n=%d", seq, err, n)
	}
}
