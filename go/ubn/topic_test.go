package ubn

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
)

type fakeChunk struct {
	value string
	at    int64
}

func chunkJSON(rows string, updated int64) string {
	return fmt.Sprintf(`{"v":2,"updated":%d,"items":%s}`, updated, rows)
}

func topicServer(t *testing.T, prefix bool, store map[string]fakeChunk, mu *sync.Mutex, hits *[]string) string {
	srv := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		*hits = append(*hits, r.URL.RequestURI()+" inm="+r.Header.Get("If-None-Match"))
		p := strings.TrimPrefix(r.URL.Path, "/net")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(p, "/presence/batch"):
			okJSON(w, `{"ok":true,"chats":{"antispam:ids":[{"agentPublicId":"agent_x","level":1,"data":{"key":"spam.ids","updated":1700}},{"agentPublicId":"agent_no","level":1,"data":{"key":"spam.ids"}}]}}`)
		case strings.HasPrefix(p, "/storage/public/agent_no") || strings.HasPrefix(p, "/storage/shared/agent_no"):
			w.WriteHeader(403)
			okJSON(w, `{"ok":false,"error":"grant_required","message":"x"}`)
		case strings.HasPrefix(p, "/storage/public/agent_x/"):
			k := strings.TrimPrefix(p, "/storage/public/agent_x/")
			c, ok := store[k]
			if !ok {
				w.WriteHeader(404)
				okJSON(w, `{"ok":false,"error":"storage_key_not_found","message":"x"}`)
				return
			}
			b, _ := json.Marshal(map[string]any{"ok": true, "key": k, "value": c.value})
			okJSON(w, string(b))
		case strings.HasPrefix(p, "/storage/public/agent_x") && prefix:
			base := r.URL.Query().Get("prefix")
			re := regexp.MustCompile("^" + regexp.QuoteMeta(base) + `(\.\d+)?$`)
			var keys []string
			for k := range store {
				if re.MatchString(k) {
					keys = append(keys, k)
				}
			}
			ord := func(k string) int {
				n, _ := strconv.Atoi(strings.TrimPrefix(strings.TrimPrefix(k, base), "."))
				return n
			}
			sort.Slice(keys, func(a, b int) bool { return ord(keys[a]) < ord(keys[b]) })
			et := `"`
			for _, k := range keys {
				et += k + ":" + strconv.FormatInt(store[k].at, 10) + "|"
			}
			et += `"`
			if r.Header.Get("If-None-Match") == et {
				w.WriteHeader(304)
				return
			}
			since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
			items := []map[string]any{}
			for _, k := range keys {
				if since == 0 || store[k].at > since {
					items = append(items, map[string]any{"key": k, "value": store[k].value, "updatedAt": store[k].at, "sizeBytes": 1})
				}
			}
			res := map[string]any{"ok": true, "items": items, "etag": et, "truncated": false, "nextCursor": nil}
			if since > 0 {
				res["keys"] = keys
			}
			b, _ := json.Marshal(res)
			okJSON(w, string(b))
		default:
			w.WriteHeader(404)
			okJSON(w, `{"ok":false,"error":"not_found","message":"no route"}`)
		}
	})
	return srv.URL + "/net"
}

func rowsString(rows []json.RawMessage) string {
	var s []string
	for _, r := range rows {
		s = append(s, string(r))
	}
	return strings.Join(s, ",")
}

func TestReadTopicPrefixCacheSince(t *testing.T) {
	store := map[string]fakeChunk{
		"spam.ids":    {chunkJSON(`[1,2]`, 1000), 1000},
		"spam.ids.10": {chunkJSON(`[7]`, 1000), 1000},
		"spam.ids.2":  {chunkJSON(`[3,4]`, 1000), 1000},
		"spam.ids.3":  {chunkJSON(`[5,6]`, 1000), 1000},
	}
	var mu sync.Mutex
	var hits []string
	c := New(Options{APIKey: "k", BaseURL: topicServer(t, true, store, &mu, &hits), Persist: "off", MaxRetries: -1, ReadPerSec: 100000})
	defer c.Close()
	ctx := context.Background()
	r, err := c.ReadTopic(ctx, "antispam:ids", TopicOptions{})
	if err != nil || len(r) != 1 {
		t.Fatalf("err=%v len=%d", err, len(r))
	}
	if got := rowsString(r[0].Rows); got != "1,2,3,4,5,6,7" {
		t.Fatalf("rows %s", got)
	}
	if r[0].Publisher != "agent_x" || r[0].Key != "spam.ids" || r[0].Updated != 1700 {
		t.Fatalf("meta %+v", r[0])
	}
	r, _ = c.ReadTopic(ctx, "antispam:ids", TopicOptions{})
	last := ""
	for _, h := range hits {
		if strings.Contains(h, "agent_x?prefix=") {
			last = h
		}
	}
	if !strings.Contains(last, "since=") || strings.HasSuffix(last, "inm=") {
		t.Fatalf("second read must be conditional: %s", last)
	}
	if got := rowsString(r[0].Rows); got != "1,2,3,4,5,6,7" {
		t.Fatalf("304 rows %s", got)
	}
	mu.Lock()
	store["spam.ids.2"] = fakeChunk{chunkJSON(`[30,40,41]`, 2000), 2000}
	delete(store, "spam.ids.3")
	mu.Unlock()
	r, _ = c.ReadTopic(ctx, "antispam:ids", TopicOptions{})
	if got := rowsString(r[0].Rows); got != "1,2,30,40,41,7" {
		t.Fatalf("after change %s", got)
	}
	for _, h := range hits {
		if strings.Contains(h, "/agent_x/spam") {
			t.Fatalf("single-key read happened: %s", h)
		}
	}
}

func TestReadTopicOldServerFallback(t *testing.T) {
	store := map[string]fakeChunk{"spam.ids": {chunkJSON(`[1]`, 1), 1}}
	var mu sync.Mutex
	var hits []string
	url := topicServer(t, false, store, &mu, &hits)
	c := New(Options{APIKey: "k", BaseURL: url, Persist: "off", MaxRetries: -1, ReadPerSec: 100000})
	defer c.Close()
	r, err := c.ReadTopic(context.Background(), "antispam:ids", TopicOptions{})
	if err != nil || len(r) != 1 || rowsString(r[0].Rows) != "1" {
		t.Fatalf("fallback: %v %+v", err, r)
	}
	c2 := New(Options{APIKey: "k", BaseURL: url, Persist: "off", MaxRetries: -1, ReadPerSec: 100000})
	defer c2.Close()
	if _, err := c2.ReadTopic(context.Background(), "antispam:ids", TopicOptions{NoPrefixFallback: true}); err == nil {
		t.Fatal("expected an error without fallback")
	}
}
