package ubn

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// incrServer behaves like the UBN server for the Major list: PUT/DELETE /presence/batch, heartbeat, digest, buckets.
type incrServer struct {
	mu                         sync.Mutex
	ids                        map[string]bool
	hasList                    bool
	seq                        int64
	puts, dels, digests, beats int
	putIDs, delIDs             []string
	bucketPosts                [][]int // bucket numbers of each POST /major/buckets
	log                        []string
}

func (s *incrServer) reset() {
	s.puts, s.dels, s.digests, s.beats = 0, 0, 0, 0
	s.putIDs, s.delIDs, s.bucketPosts, s.log = nil, nil, nil, nil
}

func (s *incrServer) sums() (string, string) {
	var m majorState
	m.reset()
	for id := range s.ids {
		m.put(id, false)
	}
	return m.digests()
}

func (s *incrServer) block() map[string]any {
	st := "none"
	if s.hasList {
		st = "active"
	}
	return map[string]any{"level": 1, "state": st, "count": len(s.ids), "sequence": s.seq, "cap": 100000}
}

func (s *incrServer) fail(w http.ResponseWriter, code int, name string, details map[string]any) {
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": name, "message": name, "details": details})
}

func (s *incrServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, r.Method+" "+r.URL.Path)
	out := map[string]any{"ok": true}
	md, dd := s.sums()
	switch {
	case r.URL.Path == "/presence/major/status":
		b := s.block()
		out["level"], out["state"], out["count"], out["sequence"] = 1, b["state"], len(s.ids), s.seq
		out["caps"] = map[string]any{"chats": 100000}
		out["membershipDigest"], out["metadataDigest"] = md, dd
	case r.URL.Path == "/presence/major/heartbeat":
		s.beats++
		if !s.hasList {
			s.fail(w, 409, "snapshot_required", nil)
			return
		}
		var b struct {
			Sequence int64  `json:"sequence"`
			M, D     string `json:"-"`
		}
		var raw map[string]any
		d, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(d, &b)
		_ = json.Unmarshal(d, &raw)
		if b.Sequence != s.seq || raw["membershipDigest"] != md || raw["metadataDigest"] != dd {
			s.fail(w, 409, "digest_mismatch", map[string]any{"server": map[string]any{"sequence": s.seq, "count": len(s.ids), "membershipDigest": md, "metadataDigest": dd}})
			return
		}
		out["state"], out["sequence"], out["count"], out["match"] = "active", s.seq, len(s.ids), true
	case r.URL.Path == "/presence/major/digest":
		s.digests++
		if !s.hasList {
			s.fail(w, 409, "snapshot_required", nil)
			return
		}
		n, m, d := make([]uint64, majorBuckets), make([]uint64, majorBuckets), make([]uint64, majorBuckets)
		for id := range s.ids {
			hm, hd, b := hashChat(id)
			n[b]++
			m[b], d[b] = (m[b]+hm)%mod52, (d[b]+hd)%mod52
		}
		out["sequence"], out["count"], out["membershipDigest"], out["metadataDigest"] = s.seq, len(s.ids), md, dd
		out["n"], out["m"], out["d"] = n, m, d
	case r.URL.Path == "/presence/major/buckets":
		var b struct {
			Sequence int64 `json:"sequence"`
			Buckets  []struct {
				B       int `json:"b"`
				Records []struct {
					ChatID string `json:"chatId"`
				} `json:"records"`
			} `json:"buckets"`
		}
		d, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(d, &b)
		if b.Sequence != s.seq {
			s.fail(w, 409, "sequence_mismatch", nil)
			return
		}
		var nums []int
		for _, bk := range b.Buckets {
			nums = append(nums, bk.B)
			keep := map[string]bool{}
			for _, rc := range bk.Records {
				keep[rc.ChatID] = true
			}
			for id := range s.ids {
				if _, _, x := hashChat(id); x == bk.B && !keep[id] {
					delete(s.ids, id)
				}
			}
			for id := range keep {
				s.ids[id] = true
			}
		}
		s.bucketPosts = append(s.bucketPosts, nums)
		out["sequence"], out["count"] = s.seq, len(s.ids)
	case r.Method == "PUT":
		s.puts++
		var b struct {
			Chats []map[string]any `json:"chats"`
		}
		d, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(d, &b)
		for _, c := range b.Chats {
			id := c["chatId"].(string)
			s.putIDs = append(s.putIDs, id)
			if c["mode"] == "roster" && !s.hasList {
				s.hasList = true
			}
			if (c["mode"] == "roster" || s.hasList) && !s.ids[id] {
				s.ids[id] = true
				s.seq++
			}
		}
		out["updated"], out["major"] = len(b.Chats), s.block()
	case r.Method == "DELETE":
		s.dels++
		for _, id := range strings.Split(r.URL.Query().Get("chatIds"), ",") {
			s.delIDs = append(s.delIDs, id)
			if s.ids[id] {
				delete(s.ids, id)
				s.seq++
			}
		}
		out["removed"], out["major"] = 1, s.block()
	}
	_ = json.NewEncoder(w).Encode(out)
}

func newIncr(t *testing.T, persist string) (*Client, *incrServer, *httptest.Server) {
	t.Helper()
	s := &incrServer{ids: map[string]bool{}}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	rosterPause = 0
	t.Cleanup(func() { rosterPause = 1500 * time.Millisecond })
	return newIncrClient(srv.URL, persist), s, srv
}

func newIncrClient(url, persist string) *Client {
	return New(Options{APIKey: "k", BaseURL: url, Persist: persist, WritePerSec: 100000, ReadPerSec: 100000})
}

func chatsN(n, from int) []RosterChat {
	out := make([]RosterChat, n)
	for i := range out {
		out[i] = RosterChat{ChatID: int64(-1000000 - from - i)}
	}
	return out
}

func idsOf(l []RosterChat) []string {
	out := make([]string, len(l))
	for i, c := range l {
		out[i] = strconv.FormatInt(c.ChatID, 10)
	}
	return out
}

func TestIncrDigestEqualsServerFormula(t *testing.T) {
	// fixture computed with the server's major.core.ts hashRecord
	ids := []string{"-1001", "-1002", "-100123456789", "42", "-1009876543210"}
	m, d := RosterDigests(ids)
	if m != "5:272d67153f9" || d != "5:2463f9c0e8d" {
		t.Fatalf("%s %s", m, d)
	}
	want := []int{68, 1183, 3948, 1409, 4081}
	for i, id := range ids {
		if _, _, b := hashChat(id); b != want[i] {
			t.Fatalf("bucket %s: %d != %d", id, b, want[i])
		}
	}
	if hm, hd, _ := hashChat("-1001"); hm != 848469168310 || hd != 839581641008 {
		t.Fatalf("%d %d", hm, hd)
	}
}

func TestIncrSecondSyncSendsNothing(t *testing.T) {
	c, s, _ := newIncr(t, "off")
	ctx := context.Background()
	list := chatsN(120, 0)
	r1, err := c.SyncAllChats(ctx, list)
	if err != nil || s.puts != 3 || r1.Count != 120 || r1.Added != 120 || s.beats != 1 {
		t.Fatalf("%+v %v puts=%d beats=%d", r1, err, s.puts, s.beats)
	}
	s.reset()
	r2, err := c.SyncAllChats(ctx, list)
	if err != nil || s.puts != 0 || s.dels != 0 || len(s.bucketPosts) != 0 || r2.Count != 120 || r2.Added != 0 || r2.Removed != 0 {
		t.Fatalf("%+v %v puts=%d dels=%d", r2, err, s.puts, s.dels)
	}
	if fmt.Sprint(s.log) != "[GET /presence/major/status POST /presence/major/heartbeat]" {
		t.Fatalf("%v", s.log)
	}
}

func TestIncrOneAddOneRemove(t *testing.T) {
	c, s, _ := newIncr(t, "off")
	ctx := context.Background()
	list := chatsN(60, 0)
	if _, err := c.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	s.reset()
	next := append(append([]RosterChat{}, list[1:]...), RosterChat{ChatID: -777})
	r, err := c.SyncAllChats(ctx, next)
	if err != nil || s.puts != 1 || fmt.Sprint(s.putIDs) != "[-777]" || s.dels != 1 || fmt.Sprint(s.delIDs) != "["+idsOf(list)[0]+"]" || len(s.bucketPosts) != 0 || r.Count != 60 {
		t.Fatalf("%+v %v puts=%v dels=%v", r, err, s.putIDs, s.delIDs)
	}
	m1, _ := s.sums()
	m2, _ := RosterDigests(idsOf(next))
	if m1 != m2 {
		t.Fatal("digest differs")
	}
}

func TestIncrSavedListSurvivesRestart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "ubn.json")
	c1, s, srv := newIncr(t, file)
	ctx := context.Background()
	list := chatsN(70, 0)
	if _, err := c1.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	c1.Close()
	s.ids["-31337"] = true // the count differs: without a saved list everything would be uploaded
	s.seq++
	s.reset()
	c2 := newIncrClient(srv.URL, file)
	defer c2.Close()
	if _, err := c2.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	if s.puts != 0 || s.dels != 0 || len(s.bucketPosts) != 1 || len(s.ids) != 70 {
		t.Fatalf("puts=%d dels=%d buckets=%v ids=%d", s.puts, s.dels, s.bucketPosts, len(s.ids))
	}
}

func TestIncrNoBaselineAndLostList(t *testing.T) {
	c0, s, srv := newIncr(t, "off")
	ctx := context.Background()
	list := chatsN(80, 0)
	if _, err := c0.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	s.reset()
	if _, err := newIncrClient(srv.URL, "off").SyncAllChats(ctx, list); err != nil { // fresh client, equal count
		t.Fatal(err)
	}
	if s.puts != 0 || s.dels != 0 || len(s.bucketPosts) != 0 {
		t.Fatalf("puts=%d", s.puts)
	}
	s.ids["-5555"] = true
	delete(s.ids, idsOf(list)[3]) // equal count, different content
	s.seq += 2
	s.reset()
	if _, err := newIncrClient(srv.URL, "off").SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	nb := 0
	for _, b := range s.bucketPosts {
		nb += len(b)
	}
	if s.puts != 0 || nb < 1 || nb > 2 || len(s.ids) != 80 || s.ids["-5555"] {
		t.Fatalf("puts=%d buckets=%v", s.puts, s.bucketPosts)
	}
	s.ids["-6666"], s.ids["-6667"] = true, true // the count differs: full upload, extras go by bucket repair
	s.seq += 2
	s.reset()
	if _, err := newIncrClient(srv.URL, "off").SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	if s.puts != 2 || len(s.ids) != 80 {
		t.Fatalf("puts=%d ids=%d", s.puts, len(s.ids))
	}
	// the server lost the list
	s.ids, s.hasList = map[string]bool{}, false
	s.reset()
	if _, err := c0.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	if s.puts != 2 || len(s.ids) != 80 {
		t.Fatalf("lost: puts=%d ids=%d", s.puts, len(s.ids))
	}
}

func TestIncrDriftRepairsOnlyThatBucket(t *testing.T) {
	c, s, _ := newIncr(t, "off")
	ctx := context.Background()
	list := chatsN(500, 0)
	if _, err := c.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	lost, junk := idsOf(list)[10], "-424242"
	delete(s.ids, lost)
	s.ids[junk] = true
	s.seq += 2
	_, _, b1 := hashChat(lost)
	_, _, b2 := hashChat(junk)
	want := []int{b1, b2}
	sort.Ints(want)
	s.reset()
	if err := c.Heartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	var sent []int
	for _, b := range s.bucketPosts {
		sent = append(sent, b...)
	}
	sort.Ints(sent)
	if b1 == b2 {
		want = want[:1]
	}
	if s.puts != 0 || s.dels != 0 || s.digests != 1 || fmt.Sprint(sent) != fmt.Sprint(want) || len(s.ids) != 500 || s.ids[junk] || !s.ids[lost] {
		t.Fatalf("puts=%d dels=%d digests=%d sent=%v want=%v", s.puts, s.dels, s.digests, sent, want)
	}
	s.reset()
	if err := c.Heartbeat(ctx); err != nil || len(s.bucketPosts) != 0 {
		t.Fatalf("not converged %v", err)
	}
}

func TestIncrOnlySequenceDiffers(t *testing.T) {
	c, s, _ := newIncr(t, "off")
	ctx := context.Background()
	if _, err := c.SyncAllChats(ctx, chatsN(30, 0)); err != nil {
		t.Fatal(err)
	}
	s.seq += 5
	s.reset()
	if err := c.Heartbeat(ctx); err != nil || s.digests != 0 || len(s.bucketPosts) != 0 || s.puts != 0 || s.beats != 2 {
		t.Fatalf("%v digests=%d beats=%d", err, s.digests, s.beats)
	}
}

func TestIncrLiveAnnounceKept(t *testing.T) {
	c, s, _ := newIncr(t, "off")
	ctx := context.Background()
	list := chatsN(40, 0)
	if _, err := c.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutPresence(ctx, []Entry{{ChatID: "-9001", Level: 1, Data: map[string]any{"activity": 3}}}); err != nil {
		t.Fatal(err)
	}
	s.reset()
	if _, err := c.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	if s.dels != 0 || s.puts != 0 || len(s.bucketPosts) != 0 || !s.ids["-9001"] {
		t.Fatalf("dels=%d puts=%d", s.dels, s.puts)
	}
	if err := c.DeletePresence(ctx, []string{"-9001"}); err != nil {
		t.Fatal(err)
	}
	s.reset()
	if _, err := c.SyncAllChats(ctx, list); err != nil {
		t.Fatal(err)
	}
	if s.dels != 0 || s.puts != 0 || len(s.bucketPosts) != 0 {
		t.Fatalf("after delete: dels=%d puts=%d", s.dels, s.puts)
	}
}
