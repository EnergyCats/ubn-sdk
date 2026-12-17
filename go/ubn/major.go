package ubn

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Major is the UBN role that keeps one full list of the bot's chats. A normal bot is not a Major:
// SyncAllChats does nothing for it and returns Level 0.

const (
	rosterGroup    = 2000 // roster entries per group in SyncAllChats; between groups it waits rosterPause
	majorTTL       = time.Hour
	heartbeatEvery = 270 * time.Second // the lease is 15 minutes, the server asks for a heartbeat every 5
	mod52          = uint64(1) << 52
	majorBuckets   = 4096
	bucketRecords  = 4500 // records per POST /presence/major/buckets (the server takes 5000)
	rosterKey      = "major:roster"
)

var rosterPause = 1500 * time.Millisecond

// MajorInfo is the "major" block of UBN answers. Read-only copy, see Client.MajorInfo.
type MajorInfo struct {
	Level    int    `json:"level"`
	State    string `json:"state"` // none, syncing, active, stale, expired
	Count    int    `json:"count"`
	Sequence int64  `json:"sequence"`
	Cap      int    `json:"cap"`
}

// RosterChat is one chat of the full list. JoinedAt is unix ms or nil.
type RosterChat struct {
	ChatID   int64
	JoinedAt *int64
}

// SyncResult is what SyncAllChats returns. Level 0 means the bot is not a Major and nothing was sent.
type SyncResult struct {
	Count    int
	Sequence int64
	Level    int
	Failed   []Failed
	Added    int // chats sent in this call
	Removed  int // chats deleted in this call
}

type majorState struct {
	mu       sync.Mutex // guards the fields below, held only for short moments
	op       sync.Mutex // one list operation at a time: sync, heartbeat, repair
	info     *MajorInfo
	at       time.Time       // when the role was last learned (zero = never)
	roster   map[string]bool // local copy of the list the server holds
	liveOnly map[string]bool // chats that got into the list through live announcements only: SyncAllChats keeps them
	sumM     uint64          // running digest sums of roster
	sumD     uint64
	rosterOn bool // a list has been synced (by this process or an earlier one with the same state file)
	loaded   bool
	dirty    bool // roster changed since the last save
	hbAt     time.Time
}

// MajorInfo returns the last known Major block, or nil (not a Major, or not known yet).
func (c *Client) MajorInfo() *MajorInfo {
	c.maj.mu.Lock()
	defer c.maj.mu.Unlock()
	if c.maj.info == nil {
		return nil
	}
	cp := *c.maj.info
	return &cp
}

// noteMajor remembers the optional "major" block of a PUT/DELETE /presence/batch answer. Its absence means a normal agent or an old server.
func (c *Client) noteMajor(raw []byte) {
	var r struct {
		Major *MajorInfo `json:"major"`
	}
	if json.Unmarshal(raw, &r) != nil {
		return
	}
	c.maj.mu.Lock()
	defer c.maj.mu.Unlock()
	if r.Major != nil && r.Major.Level > 0 {
		cp := *r.Major
		c.maj.info = &cp
	} else {
		c.maj.info = nil
	}
	c.maj.at = time.Now()
}

// MajorStatus calls GET /presence/major/status (never cached) and updates MajorInfo.
func (c *Client) MajorStatus(ctx context.Context) (*MajorInfo, error) {
	raw, err := c.send(ctx, "GET", "/presence/major/status", nil, true)
	if err != nil {
		return nil, err
	}
	var r struct {
		Level    int    `json:"level"`
		State    string `json:"state"`
		Count    int    `json:"count"`
		Sequence int64  `json:"sequence"`
		Caps     struct {
			Chats int `json:"chats"`
		} `json:"caps"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	c.maj.mu.Lock()
	defer c.maj.mu.Unlock()
	c.maj.at = time.Now()
	if r.Level > 0 {
		c.maj.info = &MajorInfo{Level: r.Level, State: r.State, Count: r.Count, Sequence: r.Sequence, Cap: r.Caps.Chats}
	} else {
		c.maj.info = nil
	}
	return c.copyInfoLocked(), nil
}

func (c *Client) copyInfoLocked() *MajorInfo {
	if c.maj.info == nil {
		return nil
	}
	cp := *c.maj.info
	return &cp
}

// ensureMajor learns the role once an hour. A server without the endpoint counts as a normal agent.
func (c *Client) ensureMajor(ctx context.Context) (*MajorInfo, error) {
	c.maj.mu.Lock()
	known := c.maj.info != nil || (!c.maj.at.IsZero() && time.Since(c.maj.at) < majorTTL)
	c.maj.mu.Unlock()
	if !known {
		if _, err := c.MajorStatus(ctx); err != nil {
			if IsOffline(err) || ctx.Err() != nil {
				return nil, err
			}
			c.maj.mu.Lock()
			c.maj.info, c.maj.at = nil, time.Now()
			c.maj.mu.Unlock()
		}
	}
	return c.MajorInfo(), nil
}

// SyncAllChats tells UBN which chats this bot is in. Pass the full current list: the client keeps the list it sent before
// (also across restarts when Persist is a file) and sends only the difference: new chats as mode "roster" records through
// PUT /presence/batch (50 per request), chats that left the list as DELETE. Nothing changed means nothing is sent
// (one status request and one heartbeat). The whole list goes out only when UBN has no list for this bot (first run, expired)
// or when there is no saved list and UBN's count differs from yours; after that the digests are checked and only the
// buckets that differ are resent. Chats added by live announcements (PutPresence) are not removed by this call;
// DeletePresence removes them. For a normal bot it does nothing and returns Level 0.
// The background loop sends the heartbeat every 5 minutes unless Persist is "off".
func (c *Client) SyncAllChats(ctx context.Context, chats []RosterChat) (SyncResult, error) {
	info, err := c.ensureMajor(ctx)
	if err != nil {
		return SyncResult{}, err
	}
	if info == nil {
		return SyncResult{}, nil
	}
	order := make([]string, 0, len(chats))
	cur := make(map[string]int64, len(chats))
	for _, ch := range chats {
		id := strconv.FormatInt(ch.ChatID, 10)
		if _, dup := cur[id]; dup {
			continue
		}
		var ja int64
		if ch.JoinedAt != nil {
			ja = *ch.JoinedAt
		}
		cur[id] = ja
		order = append(order, id)
	}
	c.maj.op.Lock()
	defer c.maj.op.Unlock()
	c.loadRoster()
	st, err := c.MajorStatus(ctx) // fresh state, count and sequence of the server's list
	if err != nil {
		return SyncResult{}, err
	}
	if st == nil {
		return SyncResult{}, nil
	}
	hasList := st.State != "none" && st.State != "expired"
	var adds, removes []string
	c.maj.mu.Lock()
	switch {
	case hasList && c.maj.rosterOn:
		for _, id := range order {
			if !c.maj.roster[id] {
				adds = append(adds, id)
			}
		}
		for id := range c.maj.roster {
			if _, in := cur[id]; !in && !c.maj.liveOnly[id] {
				removes = append(removes, id)
			}
		}
		sort.Strings(removes)
	case hasList && st.Count == len(order):
		c.maj.reset() // no saved list, but the counts agree: take it as the baseline, the digest check confirms
		for _, id := range order {
			c.maj.put(id, false)
		}
		c.maj.rosterOn = true
	default:
		c.maj.reset() // UBN has no list, or we do not know what it has and the counts differ: send everything once
		c.maj.rosterOn = true
		adds = order
	}
	for id := range cur {
		delete(c.maj.liveOnly, id) // synced explicitly from now on
	}
	c.maj.dirty = true
	c.maj.mu.Unlock()
	defer c.persistRoster()

	var failed []Failed
	added := 0
	for g := 0; g < len(adds); g += 50 {
		if g > 0 && g%rosterGroup == 0 && rosterPause > 0 {
			select {
			case <-time.After(rosterPause):
			case <-ctx.Done():
				return SyncResult{}, ctx.Err()
			}
		}
		part := adds[g:min(g+50, len(adds))]
		entries := make([]Entry, len(part))
		for i, id := range part {
			entries[i] = Entry{ChatID: id, Level: 1, Data: map[string]any{}, Mode: "roster", JoinedAt: cur[id]}
		}
		body, err := json.Marshal(map[string]any{"chats": entries})
		if err != nil {
			return SyncResult{}, err
		}
		raw, err := c.send(ctx, "PUT", "/presence/batch", body, true)
		if err != nil {
			return SyncResult{}, err
		}
		c.noteMajor(raw)
		var r struct {
			Failed []Failed `json:"failed"`
		}
		_ = json.Unmarshal(raw, &r)
		bad := map[string]bool{}
		for _, f := range r.Failed {
			bad[f.ChatID] = true
		}
		failed = append(failed, r.Failed...)
		c.maj.mu.Lock()
		for _, id := range part {
			if !bad[id] {
				c.maj.put(id, false)
				added++
			}
		}
		c.maj.dirty = true
		c.maj.mu.Unlock()
	}
	for g := 0; g < len(removes); g += 50 {
		if g > 0 && g%rosterGroup == 0 && rosterPause > 0 {
			select {
			case <-time.After(rosterPause):
			case <-ctx.Done():
				return SyncResult{}, ctx.Err()
			}
		}
		part := removes[g:min(g+50, len(removes))]
		raw, err := c.send(ctx, "DELETE", "/presence/batch?chatIds="+url.QueryEscape(strings.Join(part, ",")), nil, true)
		if err != nil {
			return SyncResult{}, err
		}
		c.noteMajor(raw)
		c.maj.mu.Lock()
		for _, id := range part {
			c.maj.del(id)
		}
		c.maj.dirty = true
		c.maj.mu.Unlock()
	}
	if err := c.verify(ctx); err != nil { // confirm the lease and the digest; only the buckets that differ are resent
		return SyncResult{Failed: failed, Added: added, Removed: len(removes)}, err
	}
	info = c.MajorInfo()
	if info == nil { // the role went away in the middle
		return SyncResult{Failed: failed, Added: added, Removed: len(removes)}, nil
	}
	return SyncResult{Count: info.Count, Sequence: info.Sequence, Level: info.Level, Failed: failed, Added: added, Removed: len(removes)}, nil
}

// ── local copy of the list the server holds (the digest is computed from it) ──

// put adds a chat and its hashes to the running sums. live: it came from a live announcement. Caller holds mu.
func (m *majorState) put(id string, live bool) {
	if m.roster == nil {
		m.roster, m.liveOnly = map[string]bool{}, map[string]bool{}
	}
	if m.roster[id] {
		return
	}
	hm, hd, _ := hashChat(id)
	m.roster[id] = true
	m.sumM, m.sumD = (m.sumM+hm)%mod52, (m.sumD+hd)%mod52
	if live {
		m.liveOnly[id] = true
	}
}

func (m *majorState) del(id string) {
	if !m.roster[id] {
		return
	}
	hm, hd, _ := hashChat(id)
	delete(m.roster, id)
	delete(m.liveOnly, id)
	m.sumM, m.sumD = (m.sumM+mod52-hm)%mod52, (m.sumD+mod52-hd)%mod52
}

func (m *majorState) reset() {
	m.roster, m.liveOnly, m.sumM, m.sumD = map[string]bool{}, map[string]bool{}, 0, 0
}

// digests: count plus the sum of the first 5 bytes of SHA-256("chat\n<id>") (and of "chat\n<id>\n{}") mod 2^52, as "<count>:<hex>". Caller holds mu.
func (m *majorState) digests() (string, string) {
	n := len(m.roster)
	return fmt.Sprintf("%d:%x", n, m.sumM), fmt.Sprintf("%d:%x", n, m.sumD)
}

// hashChat gives the hashes of a chat exactly as the server computes them (type "chat", empty metadata): m, d and the bucket 0..4095.
func hashChat(id string) (m, d uint64, bucket int) {
	a := sha256.Sum256([]byte("chat\n" + id))
	b := sha256.Sum256([]byte("chat\n" + id + "\n{}"))
	return u40(a[:]), u40(b[:]), int(binary.BigEndian.Uint32(a[6:10]) % majorBuckets)
}

func u40(b []byte) uint64 {
	return uint64(b[0])<<32 | uint64(binary.BigEndian.Uint32(b[1:5]))
}

// RosterDigests returns the digest strings of a set of chat ids, as UBN reports them in /presence/major/status.
func RosterDigests(ids []string) (membership, metadata string) {
	var m majorState
	m.reset()
	for _, id := range ids {
		m.put(id, false)
	}
	return m.digests()
}

// persistRoster saves the local list next to the queue (one key of the state file). Without a state file it lives in memory only.
func (c *Client) persistRoster() {
	c.maj.mu.Lock()
	if !c.maj.dirty {
		c.maj.mu.Unlock()
		return
	}
	c.maj.dirty = false
	var raw []byte
	if c.maj.rosterOn && c.st != nil {
		v := struct {
			IDs  []string `json:"ids"`
			Live []string `json:"live"`
		}{IDs: make([]string, 0, len(c.maj.roster)), Live: []string{}}
		for id := range c.maj.roster {
			v.IDs = append(v.IDs, id)
		}
		for id := range c.maj.liveOnly {
			v.Live = append(v.Live, id)
		}
		raw, _ = json.Marshal(v)
	}
	c.maj.mu.Unlock()
	if c.st == nil {
		return
	}
	c.mu.Lock()
	if raw != nil {
		c.st.Extra[rosterKey] = raw
	} else {
		delete(c.st.Extra, rosterKey)
	}
	c.dirty = true
	c.mu.Unlock()
}

// loadRoster reads the list saved by the previous run (once). Caller holds op.
func (c *Client) loadRoster() {
	c.maj.mu.Lock()
	if c.maj.loaded {
		c.maj.mu.Unlock()
		return
	}
	c.maj.loaded = true
	on := c.maj.rosterOn
	c.maj.mu.Unlock()
	if c.st == nil || on {
		return
	}
	c.mu.Lock()
	raw := c.st.Extra[rosterKey]
	c.mu.Unlock()
	var v struct {
		IDs  []string `json:"ids"`
		Live []string `json:"live"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &v) != nil || v.IDs == nil {
		return
	}
	c.maj.mu.Lock()
	c.maj.reset()
	for _, id := range v.IDs {
		c.maj.put(id, false)
	}
	for _, id := range v.Live {
		if c.maj.roster[id] {
			c.maj.liveOnly[id] = true
		}
	}
	c.maj.rosterOn, c.maj.dirty = true, false
	c.maj.mu.Unlock()
}

// resetRoster forgets the local list (Client.Reset).
func (c *Client) resetRoster() {
	c.maj.mu.Lock()
	c.maj.reset()
	c.maj.rosterOn, c.maj.dirty = false, false
	c.maj.mu.Unlock()
}

// rosterAdd keeps the local copy in step with live records: a Major's live record lands in the list on the server too.
func (c *Client) rosterAdd(entries []Entry) {
	c.maj.mu.Lock()
	defer c.maj.mu.Unlock()
	if c.maj.info == nil || !c.maj.rosterOn {
		return
	}
	for _, e := range entries {
		if e.ChatID != "" && e.Capability != "channel" && !c.maj.roster[e.ChatID] {
			c.maj.put(e.ChatID, e.Mode != "roster")
			c.maj.dirty = true
		}
	}
}

func (c *Client) rosterDel(ids []string) {
	c.maj.mu.Lock()
	if c.maj.rosterOn {
		for _, id := range ids {
			c.maj.del(id)
		}
		c.maj.dirty = true
	}
	c.maj.mu.Unlock()
}

// ── heartbeat, verification, repair ──

// beat sends one heartbeat with the local digest and the sequence of the last response.
func (c *Client) beat(ctx context.Context) error {
	for attempt := 0; attempt < 2; attempt++ {
		info := c.MajorInfo()
		if info == nil {
			return nil
		}
		c.maj.mu.Lock()
		md, dd := c.maj.digests()
		c.maj.mu.Unlock()
		body, _ := json.Marshal(map[string]any{"sequence": info.Sequence, "membershipDigest": md, "metadataDigest": dd})
		raw, err := c.send(ctx, "POST", "/presence/major/heartbeat", body, true)
		if err != nil {
			// only the sequence differs (somebody else changed the list): the error carries the server's numbers
			var e *Error
			if attempt == 0 && errors.As(err, &e) && e.Status == 409 && e.Code == "digest_mismatch" {
				if s, ok := e.Details["server"].(map[string]any); ok && s["membershipDigest"] == md && s["metadataDigest"] == dd {
					seq, _ := s["sequence"].(float64)
					c.maj.mu.Lock()
					if c.maj.info != nil {
						c.maj.info.Sequence = int64(seq)
					}
					c.maj.mu.Unlock()
					continue
				}
			}
			return err
		}
		var r struct {
			State    string `json:"state"`
			Count    int    `json:"count"`
			Sequence int64  `json:"sequence"`
		}
		_ = json.Unmarshal(raw, &r)
		c.maj.mu.Lock()
		c.maj.hbAt = time.Now()
		if c.maj.info != nil {
			if r.State != "" {
				c.maj.info.State = r.State
			}
			c.maj.info.Count, c.maj.info.Sequence = r.Count, r.Sequence
		}
		c.maj.mu.Unlock()
		return nil
	}
	return nil
}

// verify is a heartbeat; on a mismatch it repairs, on a missing list it sends the list again. Caller holds op.
func (c *Client) verify(ctx context.Context) error {
	err := c.beat(ctx)
	var e *Error
	if err == nil || !errors.As(err, &e) || e.Status != 409 {
		return err
	}
	switch e.Code {
	case "snapshot_required": // the server has no list (lost or expired)
		if err := c.rosterPutAll(ctx); err != nil {
			return err
		}
		return c.beat(ctx)
	case "digest_mismatch":
		return c.reconcile(ctx)
	}
	return err
}

// reconcile resends only the buckets that differ; if two repairs do not bring the digests together, the whole list is sent once more.
func (c *Client) reconcile(ctx context.Context) error {
	for i := 0; i < 2; i++ {
		err := c.repairBuckets(ctx)
		if err == nil {
			err = c.beat(ctx)
		}
		if err == nil {
			return nil
		}
		var e *Error
		if errors.As(err, &e) && e.Status == 409 && e.Code == "snapshot_required" {
			break
		}
		if IsOffline(err) || ctx.Err() != nil {
			return err
		}
	}
	if err := c.rosterPutAll(ctx); err != nil {
		return err
	}
	return c.beat(ctx)
}

// repairBuckets: GET /presence/major/digest, compare with the local buckets, POST /presence/major/buckets with the buckets that differ.
func (c *Client) repairBuckets(ctx context.Context) error {
	raw, err := c.send(ctx, "GET", "/presence/major/digest", nil, true)
	if err != nil {
		return err
	}
	var d struct {
		Sequence   int64    `json:"sequence"`
		Count      int      `json:"count"`
		Membership string   `json:"membershipDigest"`
		Metadata   string   `json:"metadataDigest"`
		N          []uint64 `json:"n"`
		M          []uint64 `json:"m"`
		D          []uint64 `json:"d"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return err
	}
	c.maj.mu.Lock()
	md, dd := c.maj.digests()
	ids := make([]string, 0, len(c.maj.roster))
	for id := range c.maj.roster {
		ids = append(ids, id)
	}
	if c.maj.info != nil {
		c.maj.info.Sequence, c.maj.info.Count = d.Sequence, d.Count
	}
	c.maj.mu.Unlock()
	if d.Membership == md && d.Metadata == dd {
		return nil // only the sequence was off
	}
	at := func(a []uint64, b int) uint64 {
		if b < len(a) {
			return a[b]
		}
		return 0
	}
	var n, sm, sd [majorBuckets]uint64
	bk := make([]uint16, len(ids))
	for i, id := range ids {
		hm, hd, b := hashChat(id)
		bk[i] = uint16(b)
		n[b]++
		sm[b], sd[b] = (sm[b]+hm)%mod52, (sd[b]+hd)%mod52
	}
	bad := map[int][]string{}
	order := []int{}
	for b := 0; b < majorBuckets; b++ {
		if n[b] != at(d.N, b) || sm[b] != at(d.M, b) || sd[b] != at(d.D, b) {
			bad[b] = []string{}
			order = append(order, b)
		}
	}
	if len(order) == 0 {
		return nil
	}
	for i, id := range ids {
		if _, ok := bad[int(bk[i])]; ok {
			bad[int(bk[i])] = append(bad[int(bk[i])], id)
		}
	}
	type rec struct {
		Type   string `json:"type"`
		ChatID string `json:"chatId"`
	}
	type bucket struct {
		B       int   `json:"b"`
		Records []rec `json:"records"`
	}
	seq := d.Sequence
	var batch []bucket
	recs := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		body, _ := json.Marshal(map[string]any{"sequence": seq, "buckets": batch})
		raw, err := c.send(ctx, "POST", "/presence/major/buckets", body, true)
		if err != nil {
			return err
		}
		var r struct {
			Sequence int64 `json:"sequence"`
			Count    int   `json:"count"`
		}
		_ = json.Unmarshal(raw, &r)
		seq = r.Sequence
		c.maj.mu.Lock()
		if c.maj.info != nil {
			c.maj.info.Sequence, c.maj.info.Count = r.Sequence, r.Count
		}
		c.maj.mu.Unlock()
		batch, recs = nil, 0
		return nil
	}
	for _, b := range order {
		lst := bad[b]
		if len(batch) > 0 && (len(batch) >= 256 || recs+len(lst) > bucketRecords) {
			if err := flush(); err != nil {
				return err
			}
		}
		rs := make([]rec, len(lst))
		for i, id := range lst {
			rs[i] = rec{"chat", id}
		}
		batch = append(batch, bucket{B: b, Records: rs})
		recs += len(lst)
	}
	return flush()
}

// rosterPutAll PUTs the whole local list (roster mode). Last resort: UBN has no list or repairs failed twice.
func (c *Client) rosterPutAll(ctx context.Context) error {
	c.maj.mu.Lock()
	ids := make([]string, 0, len(c.maj.roster))
	for id := range c.maj.roster {
		ids = append(ids, id)
	}
	c.maj.mu.Unlock()
	for g := 0; g < len(ids); g += 50 {
		if g > 0 && g%rosterGroup == 0 && rosterPause > 0 {
			select {
			case <-time.After(rosterPause):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		part := ids[g:min(g+50, len(ids))]
		entries := make([]Entry, len(part))
		for i, id := range part {
			entries[i] = Entry{ChatID: id, Level: 1, Data: map[string]any{}, Mode: "roster"}
		}
		body, _ := json.Marshal(map[string]any{"chats": entries})
		raw, err := c.send(ctx, "PUT", "/presence/batch", body, true)
		if err != nil {
			return err
		}
		c.noteMajor(raw)
	}
	return nil
}

// Heartbeat extends the lease of the Major chat list (needed every 5 minutes, otherwise the state becomes stale).
// The digest is computed from the local copy of the list; on a mismatch only the buckets that differ are resent.
// It needs SyncAllChats to have run (in this process or an earlier one with the same state file); otherwise, or for a
// normal bot, it returns nil without a request. The background loop calls it by itself unless Persist is "off".
func (c *Client) Heartbeat(ctx context.Context) error {
	info, err := c.ensureMajor(ctx)
	if err != nil || info == nil {
		return err
	}
	c.maj.op.Lock()
	defer c.maj.op.Unlock()
	c.loadRoster()
	c.maj.mu.Lock()
	on := c.maj.rosterOn
	c.maj.mu.Unlock()
	if !on {
		return nil
	}
	return c.verify(ctx)
}

func (c *Client) autoHeartbeat(ctx context.Context) {
	c.persistRoster()
	c.maj.mu.Lock()
	due := c.maj.info != nil && (c.maj.rosterOn || !c.maj.loaded) && time.Since(c.maj.hbAt) >= heartbeatEvery
	if due {
		c.maj.hbAt = time.Now() // on an error try again at the next period, not on every tick
	}
	c.maj.mu.Unlock()
	if due {
		_ = c.Heartbeat(ctx)
	}
}
