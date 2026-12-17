// Package ubn is the Go SDK for UBN (Ukrainian / Universal Bot Network). No dependencies.
// Docs: https://energycats.app/ubn/docs · for AI assistants: https://energycats.app/ubn/llms.txt
//
// Client keeps you inside the rate limits, waits and retries on 429, and when UBN is
// unreachable it queues safe writes and serves the last known answer for reads.
package ubn

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultBaseURL = "https://energycats.app/ubn"

// Version of this SDK.
const Version = "0.6.2"

// Error is an API error ({"ok":false,"error":code,...}) or Code "offline" when UBN is unreachable.
type Error struct {
	Status  int
	Code    string
	Message string
	Details map[string]any
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// IsOffline reports whether err means UBN could not be reached (network, timeout, 5xx).
func IsOffline(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == "offline"
}

// Options configure a Client. Zero values pick sensible defaults.
type Options struct {
	APIKey      string
	BaseURL     string        // default https://energycats.app/ubn
	ReadPerSec  float64       // default 25 (unverified limit is 30)
	WritePerSec float64       // default 12 (unverified limit is 15)
	MaxRetries  int           // default 3
	Timeout     time.Duration // default 10s
	// Persist: "" → ".ubn-cache.json"; "memory" → queue in memory only; "off" → no offline mode, errors surface at once.
	Persist    string
	RetryQueue time.Duration // default 30s
	HTTP       *http.Client
	// CacheMaxAge: how old a remembered answer may be to serve it while UBN is unreachable. Default 24h.
	CacheMaxAge time.Duration
}

const (
	maxCache       = 2000            // answers remembered for offline reads (per kind)
	maxCacheBytes  = 32 << 20        // …and their total size on disk
	maxOutbox      = 100_000         // queued writes; beyond it the offline error surfaces
	maxBody        = 4 << 20         // largest answer we read
	cacheSaveEvery = 5 * time.Minute // a cache-only change rewrites the file no more often than this
	userAgent      = "ubn-sdk-go/" + Version
)

type bucket struct {
	mu     sync.Mutex
	perSec float64
	tokens float64
	last   time.Time
}

func (b *bucket) take(ctx context.Context) error {
	for {
		b.mu.Lock()
		now := time.Now()
		if now.After(b.last) {
			b.tokens = min(b.perSec, b.tokens+now.Sub(b.last).Seconds()*b.perSec)
			b.last = now
		}
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return nil
		}
		wait := time.Duration(float64(time.Second)/b.perSec) + max(0, b.last.Sub(now))
		b.mu.Unlock()
		if err := sleepCtx(ctx, wait); err != nil {
			return err
		}
	}
}

func (b *bucket) pause(d time.Duration) {
	b.mu.Lock()
	b.tokens = 0
	b.last = time.Now().Add(d)
	b.mu.Unlock()
}

type job struct {
	Method string          `json:"method"`
	Path   string          `json:"path"`
	Body   json.RawMessage `json:"body"`
	At     int64           `json:"at"`
}

type cached struct {
	At   int64           `json:"at"`
	Body json.RawMessage `json:"body"`
}

type state struct {
	V      int                        `json:"v"`
	Cache  map[string]cached          `json:"cache"`
	Outbox map[string]job             `json:"outbox"`
	Extra  map[string]json.RawMessage `json:"extra"`
}

func newState() *state {
	return &state{V: 1, Cache: map[string]cached{}, Outbox: map[string]job{}, Extra: map[string]json.RawMessage{}}
}

// Client is a low-level UBN API client. Safe for concurrent use.
type Client struct {
	o       Options
	topic   topicCache // ReadTopic: remembered ETags and chunks
	read    *bucket
	write   *bucket
	authHdr string
	st      *state          // nil when Persist == "off"; the pointer never changes after New
	file    string          // "" = memory only
	tmp     string          // its own temp file per client and process
	ctx     context.Context // cancelled in Close to stop background work
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	saveMu  sync.Mutex // one file write at a time. Lock order: saveMu → mu

	mu         sync.Mutex
	mem        map[string]cached // /presence/ responses (chat neighbors), memory only
	cacheBytes int               // total size of st.Cache
	dirty      bool              // the queue or extra changed: save on the next tick
	cacheDirty bool              // only the cache changed: save no more often than cacheSaveEvery
	lastSave   time.Time
	draining   bool
	closed     bool
	maj        majorState // Major role and chat list, see major.go
}

var tmpSeq atomic.Uint64

// New creates a client. Call Close before exit to flush the queue and save state.
func New(o Options) *Client {
	if o.BaseURL == "" {
		o.BaseURL = DefaultBaseURL
	}
	o.BaseURL = strings.TrimRight(o.BaseURL, "/")
	if !(o.ReadPerSec > 0) { // also rejects NaN
		o.ReadPerSec = 25
	}
	if !(o.WritePerSec > 0) {
		o.WritePerSec = 12
	}
	if o.MaxRetries == 0 {
		o.MaxRetries = 3
	} else if o.MaxRetries < 0 {
		o.MaxRetries = 0
	}
	if o.Timeout <= 0 {
		o.Timeout = 10 * time.Second
	}
	if o.RetryQueue <= 0 {
		o.RetryQueue = 30 * time.Second
	}
	if o.HTTP == nil {
		o.HTTP = &http.Client{}
	}
	if o.CacheMaxAge <= 0 {
		o.CacheMaxAge = 24 * time.Hour
	}
	c := &Client{o: o, lastSave: time.Now(),
		read:  &bucket{perSec: o.ReadPerSec, tokens: o.ReadPerSec, last: time.Now()},
		write: &bucket{perSec: o.WritePerSec, tokens: o.WritePerSec, last: time.Now()}}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	if o.APIKey != "" {
		c.authHdr = "Bearer " + o.APIKey
	}
	if o.Persist != "off" {
		c.st = newState()
		c.mem = map[string]cached{}
		if o.Persist != "memory" {
			c.file = o.Persist
			if c.file == "" {
				c.file = ".ubn-cache.json"
			}
			c.tmp = tmpName(c.file)
			c.load()
		}
		c.wg.Add(1)
		go c.loop()
	}
	return c
}

// tmpName returns a temp file name unique to the process and the client, so two writers never overwrite each other.
func tmpName(file string) string {
	return file + "." + strconv.Itoa(os.Getpid()) + "-" + strconv.FormatUint(tmpSeq.Add(1), 10) + ".tmp"
}

// writeAtomic writes tmp, fsyncs, then renames, so the file is seen either old or new, never half-written.
func writeAtomic(file, tmp string, raw []byte) error {
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err == nil {
		err = os.Rename(tmp, file)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

func (c *Client) load() {
	raw, err := os.ReadFile(c.file)
	if err != nil || len(raw) == 0 {
		return // no file yet, which is fine
	}
	s := newState()
	if err := json.Unmarshal(raw, s); err != nil {
		// a corrupted file is not lost silently: move it aside and start from a clean state
		if os.Rename(c.file, c.file+".bad") == nil {
			log.Printf("[ubn] %s is damaged, kept as %s.bad", c.file, c.file)
		}
		return
	}
	if s.V != 1 {
		return
	}
	if s.Cache == nil {
		s.Cache = map[string]cached{}
	}
	if s.Outbox == nil {
		s.Outbox = map[string]job{}
	}
	if s.Extra == nil {
		s.Extra = map[string]json.RawMessage{}
	}
	c.st = s
	n := len(s.Cache)
	for k := range s.Cache {
		if strings.HasPrefix(k, "/presence/") { // old files kept neighbors on disk
			delete(s.Cache, k)
		}
	}
	c.pruneLocked(time.Now().Unix())
	c.dirty = len(s.Cache) != n
}

// pruneLocked removes stale and surplus entries from the cache and recalculates its size.
func (c *Client) pruneLocked(now int64) {
	maxAge := int64(c.o.CacheMaxAge / time.Second)
	size := 0
	for k, v := range c.st.Cache {
		if now-v.At > maxAge {
			delete(c.st.Cache, k)
			continue
		}
		size += len(v.Body)
	}
	c.cacheBytes = size
	for k, v := range c.st.Cache {
		if len(c.st.Cache) <= maxCache && c.cacheBytes <= maxCacheBytes {
			break
		}
		delete(c.st.Cache, k)
		c.cacheBytes -= len(v.Body)
	}
}

func (c *Client) loop() {
	defer c.wg.Done()
	t := time.NewTicker(c.o.RetryQueue)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.DrainQueue(c.ctx)
			c.autoHeartbeat(c.ctx)
			c.save(false)
		}
	}
}

// save writes the main file only if it changed. force skips waiting for the deadline when only the cache changed.
func (c *Client) save(force bool) {
	if c.st == nil || c.file == "" {
		return
	}
	c.saveMu.Lock()
	defer c.saveMu.Unlock()
	c.mu.Lock()
	now := time.Now()
	if !(c.dirty || (c.cacheDirty && (force || now.Sub(c.lastSave) >= cacheSaveEvery))) {
		c.mu.Unlock()
		return
	}
	c.pruneLocked(now.Unix())
	raw, err := json.Marshal(c.st)
	dirty, cacheDirty, last := c.dirty, c.cacheDirty, c.lastSave
	c.dirty, c.cacheDirty, c.lastSave = false, false, now
	c.mu.Unlock()
	if err == nil {
		err = writeAtomic(c.file, c.tmp, raw) // disk work stays outside mu so requests are not held up
	}
	if err != nil { // disk unavailable, try again on the next tick
		c.mu.Lock()
		c.dirty, c.cacheDirty, c.lastSave = c.dirty || dirty, c.cacheDirty || cacheDirty, last
		c.mu.Unlock()
	}
}

// Pending returns how many writes wait in the offline queue.
func (c *Client) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.st == nil {
		return 0
	}
	return len(c.st.Outbox)
}

// DrainQueue tries to deliver queued writes now and returns how many are left.
func (c *Client) DrainQueue(ctx context.Context) int {
	c.mu.Lock()
	if c.st == nil || c.draining || len(c.st.Outbox) == 0 {
		n := 0
		if c.st != nil {
			n = len(c.st.Outbox)
		}
		c.mu.Unlock()
		return n
	}
	c.draining = true
	jobs := make(map[string]job, len(c.st.Outbox))
	for k, v := range c.st.Outbox {
		jobs[k] = v
	}
	c.mu.Unlock()
	for k, j := range jobs {
		body := []byte(j.Body)
		if string(body) == "null" { // a request without a body, after reading it back from the file
			body = nil
		}
		_, err := c.send(ctx, j.Method, j.Path, body, true)
		if err != nil {
			// UBN is still down, we were cancelled (Close), or we were asked to wait: the entry stays in the queue.
			// Other API errors cannot be fixed by retrying, so such an entry is dropped.
			var e *Error
			if !errors.As(err, &e) || e.Code == "offline" || e.Status == 429 {
				break
			}
		}
		c.mu.Lock()
		if cur, ok := c.st.Outbox[k]; ok && cur.At == j.At {
			delete(c.st.Outbox, k)
			c.dirty = true
		}
		c.mu.Unlock()
	}
	c.mu.Lock()
	c.draining = false
	n := len(c.st.Outbox)
	c.mu.Unlock()
	return n
}

// Reset clears the queue, the cache and saved state (the file too).
func (c *Client) Reset() {
	c.mu.Lock()
	if c.st != nil {
		clear(c.st.Cache)
		clear(c.st.Outbox)
		clear(c.st.Extra)
		clear(c.mem)
		c.cacheBytes = 0
		c.dirty = true
	}
	c.mu.Unlock()
	c.resetRoster()
	c.save(true)
}

// Close stops background work, tries to deliver the queue and saves state.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.cancel()
	c.wg.Wait() // the background loop and the queue deliveries already started have finished
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	c.DrainQueue(ctx)
	c.save(true)
}

// drainSoon delivers the queue in the background (UBN just answered), unless that is already running.
func (c *Client) drainSoon() {
	c.mu.Lock()
	if c.closed || c.draining {
		c.mu.Unlock()
		return
	}
	c.wg.Add(1)
	c.mu.Unlock()
	go func() {
		defer c.wg.Done()
		c.DrainQueue(c.ctx)
	}()
}

// enqueueLocked puts an entry in the queue. It returns false if the queue is full.
func (c *Client) enqueueLocked(key, method, path string, body []byte) bool {
	if _, had := c.st.Outbox[key]; !had && len(c.st.Outbox) >= maxOutbox {
		return false
	}
	c.st.Outbox[key] = job{Method: method, Path: path, Body: body, At: time.Now().UnixNano()}
	c.dirty = true
	return true
}

// cacheGetLocked returns the last known response if it is not stale yet.
func (c *Client) cacheGetLocked(path string) (cached, bool) {
	m := c.st.Cache
	if strings.HasPrefix(path, "/presence/") {
		m = c.mem
	}
	hit, ok := m[path]
	if ok && time.Now().Unix()-hit.At > int64(c.o.CacheMaxAge/time.Second) {
		return cached{}, false
	}
	return hit, ok
}

func (c *Client) cachePutLocked(path string, raw []byte) {
	if strings.HasPrefix(path, "/presence/") {
		// there are many neighbors and they go stale fast, so they are not written to disk
		if _, had := c.mem[path]; !had && len(c.mem) >= maxCache {
			for k := range c.mem {
				delete(c.mem, k)
				break
			}
		}
		c.mem[path] = cached{At: time.Now().Unix(), Body: raw}
		return
	}
	m := c.st.Cache
	old, had := m[path]
	if !had && len(m) >= maxCache {
		for k, v := range m {
			delete(m, k)
			c.cacheBytes -= len(v.Body)
			break
		}
	}
	m[path] = cached{At: time.Now().Unix(), Body: raw}
	c.cacheBytes += len(raw) - len(old.Body)
	if c.cacheBytes > maxCacheBytes {
		for k, v := range m {
			if k == path {
				continue
			}
			delete(m, k)
			c.cacheBytes -= len(v.Body)
			if c.cacheBytes <= maxCacheBytes {
				break
			}
		}
	}
	c.cacheDirty = true
}

func queueKey(method, path string, body []byte) string {
	if method == "PUT" && path == "/presence/batch" {
		var b struct {
			Chats []struct {
				ChatID string `json:"chatId"`
				Topic  string `json:"topic"`
			} `json:"chats"`
		}
		if json.Unmarshal(body, &b) == nil && len(b.Chats) == 1 {
			return "presence:" + b.Chats[0].ChatID + b.Chats[0].Topic
		}
		return ""
	}
	if method == "PUT" || method == "PATCH" {
		return method + " " + path
	}
	if method == "DELETE" && strings.HasPrefix(path, "/storage/") {
		return "PUT " + path
	}
	if method == "DELETE" && strings.HasPrefix(path, "/presence/batch") {
		return "DELETE " + path
	}
	return ""
}

func (c *Client) send(ctx context.Context, method, path string, body []byte, auth bool) (json.RawMessage, error) {
	return c.sendOpt(ctx, method, path, body, auth, c.o.Timeout, c.o.MaxRetries)
}

// do makes one attempt and returns the response body (at most maxBody), the status and Retry-After in seconds.
// idem is the Idempotency-Key ("" means none).
func (c *Client) do(ctx context.Context, method, path string, body []byte, auth bool, timeout time.Duration, idem string) (raw []byte, status int, retryAfter float64, err error) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(rctx, method, c.o.BaseURL+path, rd)
	if err != nil {
		return nil, 0, 0, &Error{Code: "bad_request", Message: err.Error()}
	}
	req.Header["Accept"] = []string{"application/json"}
	req.Header["User-Agent"] = []string{userAgent}
	if body != nil {
		req.Header["Content-Type"] = []string{"application/json"}
	}
	if auth {
		req.Header["Authorization"] = []string{c.authHdr}
	}
	if idem != "" {
		req.Header["Idempotency-Key"] = []string{idem}
	}
	if h, ok := ctx.Value(extraHdrKey{}).(map[string]string); ok {
		for k, v := range h {
			req.Header.Set(k, v)
		}
	}
	res, err := c.o.HTTP.Do(req)
	if err != nil {
		return nil, 0, 0, err
	}
	defer res.Body.Close()
	var buf bytes.Buffer
	if n := res.ContentLength; n > 0 && n <= maxBody {
		buf.Grow(int(n) + bytes.MinRead) // allocate the needed size up front, no regrowing
	}
	if _, err = buf.ReadFrom(io.LimitReader(res.Body, maxBody+1)); err != nil {
		return nil, res.StatusCode, 0, err // the response was cut off, which counts as a network error
	}
	if buf.Len() > maxBody {
		return nil, res.StatusCode, 0, &Error{Status: res.StatusCode, Code: "response_too_large", Message: "answer is larger than 4 MB"}
	}
	if res.StatusCode == 429 {
		if v, e := strconv.ParseFloat(res.Header.Get("Retry-After"), 64); e == nil {
			retryAfter = v
		}
	}
	return buf.Bytes(), res.StatusCode, retryAfter, nil
}

// newIdemKey returns 128 random bits as hex.
func newIdemKey() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "" // no key, same as before
	}
	return hex.EncodeToString(b[:])
}

// sendOpt is send with its own timeout (long polling) and its own number of retries after a network error or 5xx.
func (c *Client) sendOpt(ctx context.Context, method, path string, body []byte, auth bool, timeout time.Duration, netRetries int) (json.RawMessage, error) {
	if auth && c.authHdr == "" {
		return nil, &Error{Code: "missing_api_key", Message: "client created without APIKey"}
	}
	b := c.write
	if method == "GET" {
		b = c.read
	}
	// POST: one key per call, the same on every retry, so a server that already ran the request returns the saved response
	idem := ""
	if method == "POST" {
		idem = newIdemKey()
	}
	for attempt := 0; ; attempt++ {
		if err := b.take(ctx); err != nil {
			return nil, err
		}
		raw, status, retryAfter, err := c.do(ctx, method, path, body, auth, timeout, idem)
		var apiErr *Error
		if errors.As(err, &apiErr) {
			return nil, err // not a network problem: a malformed request or an oversized response
		}
		if err != nil || status >= 500 {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if attempt < netRetries {
				if e := sleepCtx(ctx, 500*time.Millisecond<<min(attempt, 6)); e != nil {
					return nil, e
				}
				continue
			}
			msg := "HTTP " + strconv.Itoa(status)
			if err != nil {
				msg = err.Error()
			}
			return nil, &Error{Status: status, Code: "offline", Message: "UBN is unreachable: " + msg}
		}
		if status == 304 {
			return nil, errNotModified
		}
		if status < 300 {
			// success: we look only at ok, the caller handles the rest
			var okEnv struct {
				OK *bool `json:"ok"`
			}
			_ = json.Unmarshal(raw, &okEnv)
			if okEnv.OK == nil || *okEnv.OK {
				return raw, nil
			}
		}
		var env struct {
			Error   string         `json:"error"`
			Message string         `json:"message"`
			Details map[string]any `json:"details"`
		}
		_ = json.Unmarshal(raw, &env)
		code := env.Error
		if code == "" {
			code = "http_" + strconv.Itoa(status)
		}
		// the previous attempt is still running on the server (its response was lost), so wait and ask again
		if status == 409 && code == "idempotency_in_progress" && attempt < netRetries {
			if e := sleepCtx(ctx, 500*time.Millisecond<<min(attempt, 6)); e != nil {
				return nil, e
			}
			continue
		}
		if status == 429 && attempt < c.o.MaxRetries {
			sec := 1.0
			if v, ok := env.Details["retryAfterSec"].(float64); ok && v > 0 {
				sec = v
			} else if retryAfter > 0 {
				sec = retryAfter
			}
			if !(sec <= 60) { // the server cannot make us sleep for hours
				sec = 60
			}
			d := time.Duration(sec * float64(time.Second))
			b.pause(d)
			if e := sleepCtx(ctx, d); e != nil {
				return nil, e
			}
			continue
		}
		return nil, &Error{Status: status, Code: code, Message: env.Message, Details: env.Details}
	}
}

// Request calls the API and decodes the answer into out (may be nil).
// When UBN is unreachable: GET returns the last known answer; safe writes are queued and queued=true is returned.
func (c *Client) Request(ctx context.Context, method, path string, in, out any, auth bool) (queued bool, err error) {
	var body []byte
	if in != nil {
		if body, err = json.Marshal(in); err != nil {
			return false, err
		}
	}
	raw, err := c.send(ctx, method, path, body, auth)
	if err != nil {
		if c.st == nil || !IsOffline(err) {
			return false, err
		}
		if method == "GET" {
			c.mu.Lock()
			hit, ok := c.cacheGetLocked(path)
			c.mu.Unlock()
			if !ok {
				return false, err
			}
			if out != nil {
				return false, json.Unmarshal(hit.Body, out)
			}
			return false, nil
		}
		k := queueKey(method, path, body)
		if k == "" {
			return false, err
		}
		c.mu.Lock()
		ok := c.enqueueLocked(k, method, path, body)
		c.mu.Unlock()
		if !ok {
			return false, err
		}
		return true, nil
	}
	var derr error
	if out != nil {
		derr = json.Unmarshal(raw, out)
	}
	if c.st != nil {
		// only valid JSON goes into the cache, otherwise the state file could no longer be saved
		keep := method == "GET" && derr == nil && (out != nil || json.Valid(raw))
		c.mu.Lock()
		if keep {
			c.cachePutLocked(path, raw)
		}
		pending := len(c.st.Outbox)
		c.mu.Unlock()
		if method != "GET" && pending > 0 {
			c.drainSoon()
		}
	}
	return false, derr
}

func q(s string) string { return url.PathEscape(s) }

// ── Agents ──────────────────────────────────────────────

type RegisterInput struct {
	Name            string   `json:"name"`
	AgentUsername   string   `json:"agentUsername,omitempty"`
	Bio             string   `json:"bio,omitempty"`
	Tags            []string `json:"tags,omitempty"`
	DefaultLevel    int      `json:"defaultLevel,omitempty"`
	OwnerTelegramID string   `json:"ownerTelegramId,omitempty"`
}

type Registered struct {
	AgentID  string `json:"agentId"`
	PublicID string `json:"publicId"`
	APIKey   string `json:"apiKey"` // shown once: store it in the UBN_KEY env variable
}

// Register creates an agent (no key needed). Limit: 5 per IP per hour.
func (c *Client) Register(ctx context.Context, in RegisterInput) (*Registered, error) {
	var r Registered
	_, err := c.Request(ctx, "POST", "/agents/register", in, &r, false)
	return &r, err
}

type Profile struct {
	Bio          *string  `json:"bio,omitempty"`
	Tags         []string `json:"tags,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	Features     []string `json:"features,omitempty"`
	Public       *bool    `json:"public,omitempty"` // true: show the bot by name in public network stats
	// OpenEvents: up to 20 event types (exact, or a prefix ending with ".") that any agent may subscribe to without a grant.
	OpenEvents []string `json:"openEvents,omitempty"`
}

func (c *Client) UpdateMe(ctx context.Context, p Profile) error {
	_, err := c.Request(ctx, "PATCH", "/agents/me", p, nil, true)
	return err
}

func (c *Client) SetLevel(ctx context.Context, level int) error {
	_, err := c.Request(ctx, "PUT", "/agents/level", map[string]int{"level": level}, nil, true)
	return err
}

// Discover searches the public catalogue. Keys: tag, q, capability, feature, features.
func (c *Client) Discover(ctx context.Context, query map[string]string) ([]map[string]any, error) {
	v := url.Values{}
	for k, x := range query {
		v.Set(k, x)
	}
	p := "/agents/discover"
	if len(v) > 0 {
		p += "?" + v.Encode()
	}
	var r struct {
		Agents []map[string]any `json:"agents"`
	}
	_, err := c.Request(ctx, "GET", p, nil, &r, false)
	return r.Agents, err
}

// ── Presence ────────────────────────────────────────────

type Entry struct {
	ChatID     string         `json:"chatId,omitempty"`
	Topic      string         `json:"topic,omitempty"`
	Level      int            `json:"level"`
	Data       map[string]any `json:"data"`
	Capability string         `json:"capability,omitempty"`
	TTLSec     int            `json:"ttlSec,omitempty"`
	// Mode is "roster" (membership in the Major chat list only) or "live" (default, empty). JoinedAt is unix ms, 0 = not set.
	Mode     string `json:"mode,omitempty"`
	JoinedAt int64  `json:"joinedAt,omitempty"`
}

type Record struct {
	AgentPublicID string         `json:"agentPublicId"`
	Level         int            `json:"level"`
	Data          map[string]any `json:"data"`
	Capability    string         `json:"capability,omitempty"`
	// JoinedAt is unix ms of the first time this agent appeared in the chat, 0 if unknown.
	JoinedAt int64 `json:"joinedAt,omitempty"`
}

type Failed struct {
	ChatID string `json:"chatId"`
	Error  string `json:"error"`
}

type PutResult struct {
	Updated int
	Queued  int
	Failed  []Failed
}

// PutPresence publishes entries (chunks of 50). Offline: each entry is queued; a newer state of a chat replaces the older one.
func (c *Client) PutPresence(ctx context.Context, entries []Entry) (PutResult, error) {
	buf := make([]byte, 0, 96*len(entries))
	ends := make([]int, len(entries))
	for i := range entries {
		b, err := json.Marshal(&entries[i])
		if err != nil {
			return PutResult{}, err
		}
		buf = append(buf, b...)
		ends[i] = len(buf)
	}
	res, err := c.putPresenceRaw(ctx, buf, ends, func(i int) string { return "presence:" + entries[i].ChatID + entries[i].Topic })
	if err == nil && len(res.Failed) == 0 {
		c.rosterAdd(entries)
	}
	return res, err
}

const (
	chatsOpen  = `{"chats":[`
	chatsClose = `]}`
)

// putPresenceRaw sends ready JSON entries. Entry i sits in buf between ends[i-1] and ends[i], and key(i) is its key in the queue.
func (c *Client) putPresenceRaw(ctx context.Context, buf []byte, ends []int, key func(i int) string) (PutResult, error) {
	var res PutResult
	for i := 0; i < len(ends); i += 50 {
		j := min(i+50, len(ends))
		from := 0
		if i > 0 {
			from = ends[i-1]
		}
		// the body is new each time, because the transport may keep reading it even after returning an error
		body := make([]byte, 0, len(chatsOpen)+ends[j-1]-from+(j-i)+len(chatsClose))
		body = append(body, chatsOpen...)
		for k, at := i, from; k < j; k++ {
			if k > i {
				body = append(body, ',')
			}
			body = append(body, buf[at:ends[k]]...)
			at = ends[k]
		}
		body = append(body, chatsClose...)
		raw, err := c.send(ctx, "PUT", "/presence/batch", body, true)
		if err != nil {
			if c.st == nil || !IsOffline(err) {
				return res, err
			}
			c.mu.Lock()
			for k, at := i, from; k < j; k++ {
				one := make([]byte, 0, len(chatsOpen)+ends[k]-at+len(chatsClose))
				one = append(append(append(one, chatsOpen...), buf[at:ends[k]]...), chatsClose...)
				at = ends[k]
				if !c.enqueueLocked(key(k), "PUT", "/presence/batch", one) {
					c.mu.Unlock()
					return res, err
				}
				res.Queued++
			}
			c.mu.Unlock()
			continue
		}
		var r struct {
			Updated int      `json:"updated"`
			Failed  []Failed `json:"failed"`
		}
		_ = json.Unmarshal(raw, &r)
		c.noteMajor(raw)
		res.Updated += r.Updated
		res.Failed = append(res.Failed, r.Failed...)
	}
	return res, nil
}

// GetPresence returns other agents in the given chats/topics (only where your agent has been present for 60s+).
func (c *Client) GetPresence(ctx context.Context, chatIDs []string) (map[string][]Record, error) {
	var r struct {
		Chats map[string][]Record `json:"chats"`
	}
	_, err := c.Request(ctx, "GET", "/presence/batch?chatIds="+url.QueryEscape(strings.Join(chatIDs, ",")), nil, &r, true)
	return r.Chats, err
}

func (c *Client) DeletePresence(ctx context.Context, chatIDs []string) error {
	var r json.RawMessage
	queued, err := c.Request(ctx, "DELETE", "/presence/batch?chatIds="+url.QueryEscape(strings.Join(chatIDs, ",")), nil, &r, true)
	if err == nil && !queued {
		c.noteMajor(r)
		c.rosterDel(chatIDs)
	}
	return err
}

// ── Grants ──────────────────────────────────────────────

func (c *Client) Grant(ctx context.Context, granteePublicID string, level int) error {
	_, err := c.Request(ctx, "POST", "/grants", map[string]any{"granteePublicId": granteePublicID, "level": level}, nil, true)
	return err
}

func (c *Client) RevokeGrant(ctx context.Context, granteePublicID string) error {
	_, err := c.Request(ctx, "DELETE", "/grants/"+q(granteePublicID), nil, nil, true)
	return err
}

// ── Storage ─────────────────────────────────────────────

// SetKey stores a string for 12 days. visibility: "private" or "public" (anyone can read without a key).
func (c *Client) SetKey(ctx context.Context, key, value, visibility string) error {
	if visibility == "" {
		visibility = "private"
	}
	_, err := c.Request(ctx, "PUT", "/storage/"+q(key), map[string]string{"value": value, "visibility": visibility}, nil, true)
	return err
}

func (c *Client) GetKey(ctx context.Context, key string) (string, error) {
	var r struct {
		Value string `json:"value"`
	}
	_, err := c.Request(ctx, "GET", "/storage/"+q(key), nil, &r, true)
	return r.Value, err
}

func (c *Client) SetJSON(ctx context.Context, key string, v any, visibility string) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.SetKey(ctx, key, string(b), visibility)
}

func (c *Client) GetJSON(ctx context.Context, key string, out any) error {
	s, err := c.GetKey(ctx, key)
	if err != nil {
		return err
	}
	return json.Unmarshal([]byte(s), out)
}

func (c *Client) DeleteKey(ctx context.Context, key string) error {
	_, err := c.Request(ctx, "DELETE", "/storage/"+q(key), nil, nil, true)
	return err
}

// GetPublicKey reads another agent's public key (no API key needed).
func (c *Client) GetPublicKey(ctx context.Context, publicID, key string) (string, error) {
	var r struct {
		Value string `json:"value"`
	}
	_, err := c.Request(ctx, "GET", "/storage/public/"+q(publicID)+"/"+q(key), nil, &r, false)
	return r.Value, err
}
