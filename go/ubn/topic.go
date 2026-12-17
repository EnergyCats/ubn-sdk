package ubn

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// errNotModified is a 304 answer to a conditional read (If-None-Match).
var errNotModified = errors.New("not modified")

type extraHdrKey struct{}

const (
	maxTopicKeys  = 200 // announced keys of one publisher that we are willing to read (foreign data)
	topicPageSize = 50  // chunks per prefix request: 50 x 64 KB stays under the 4 MB answer limit
)

// TopicRows is one publisher's base in a topic: all its rows in chunk order.
type TopicRows struct {
	Publisher string
	Key       string // the base key (spam.ids); chunks are spam.ids, spam.ids.2, ...
	Rows      []json.RawMessage
	Updated   int64 // unix seconds from the announcement, or from the chunks if it carries none
}

// TopicOptions for ReadTopic.
type TopicOptions struct {
	Shared bool // read keys with visibility "grants" too (needs a level-3 grant from each publisher)
	// NoPrefixFallback: with an older UBN (no prefix reads) return the error instead of reading chunk by chunk.
	NoPrefixFallback bool
}

type topicChunk struct {
	rows    []json.RawMessage
	at      int64 // storage updatedAt, unix ms
	updated int64 // "updated" inside the chunk, unix seconds
}

type topicEntry struct {
	etag   string
	since  int64
	chunks map[string]topicChunk
}

type topicCache struct {
	mu       sync.Mutex
	m        map[string]*topicEntry
	noPrefix bool
}

// ReadTopic returns all publishers of a topic with their rows, one request per publisher.
// Publishers are found through presence (data.key or data.keys, as PutRows-style publishers announce them), then
// all chunks (base, base.2, base.3...) come in one prefix read. The client remembers the ETag and the newest chunk
// time per publisher: an unchanged base costs one cheap 304, a changed one returns only the changed chunks.
// Publishers without your grant (for "grants") are skipped.
func (c *Client) ReadTopic(ctx context.Context, topic string, opt TopicOptions) ([]TopicRows, error) {
	chats, err := c.GetPresence(ctx, []string{topic})
	if err != nil {
		return nil, err
	}
	var out []TopicRows
	for _, rec := range chats[topic] {
		var keys []string
		if arr, ok := rec.Data["keys"].([]any); ok {
			for _, v := range arr {
				if s, ok := v.(string); ok && len(keys) < maxTopicKeys {
					keys = append(keys, s)
				}
			}
		} else if s, ok := rec.Data["key"].(string); ok {
			keys = []string{s}
		}
		if rec.AgentPublicID == "" || len(keys) == 0 {
			continue
		}
		rows, updated, err := c.readChunks(ctx, rec.AgentPublicID, keys, opt)
		if err != nil {
			var e *Error
			if errors.As(err, &e) && !(opt.NoPrefixFallback && e.Code == "not_found") {
				continue // no grant, blocked, no key: skip this publisher
			}
			return nil, err
		}
		if u, ok := rec.Data["updated"].(float64); ok && u > 0 {
			updated = int64(u)
		}
		out = append(out, TopicRows{Publisher: rec.AgentPublicID, Key: keys[0], Rows: rows, Updated: updated})
	}
	return out, nil
}

func (c *Client) readChunks(ctx context.Context, pub string, keys []string, opt TopicOptions) ([]json.RawMessage, int64, error) {
	base := keys[0]
	tc := &c.topic
	tc.mu.Lock()
	noPrefix := tc.noPrefix
	tc.mu.Unlock()
	if noPrefix {
		if opt.NoPrefixFallback {
			return nil, 0, &Error{Status: 404, Code: "not_found", Message: "UBN has no prefix reads"}
		}
		return c.chunksByKeys(ctx, pub, keys, opt.Shared)
	}
	kind := "public"
	if opt.Shared {
		kind = "shared"
	}
	ck := kind + "|" + pub + "|" + base
	tc.mu.Lock()
	var cached *topicEntry
	if e := tc.m[ck]; e != nil {
		cp := *e // the entry is replaced, never changed in place
		cached = &cp
	}
	tc.mu.Unlock()

	root := "/storage/" + kind + "/" + q(pub) + "?prefix=" + url.QueryEscape(base) + "&limit=" + strconv.Itoa(topicPageSize)
	fresh := map[string]topicChunk{}
	var allKeys []string
	haveKeys := false
	etag, cursor := "", ""
	for page := 0; page < 1000; page++ {
		path := root
		if cached != nil && cached.since > 0 {
			path += "&since=" + strconv.FormatInt(cached.since, 10)
		}
		if cursor != "" {
			path += "&cursor=" + url.QueryEscape(cursor)
		}
		rctx := ctx
		if cached != nil && cursor == "" {
			rctx = context.WithValue(ctx, extraHdrKey{}, map[string]string{"If-None-Match": cached.etag})
		}
		raw, err := c.send(rctx, "GET", path, nil, opt.Shared)
		if errors.Is(err, errNotModified) && cached != nil {
			return mergeChunks(cached.chunks)
		}
		if err != nil {
			var e *Error
			if errors.As(err, &e) && e.Status == 404 && e.Code == "not_found" {
				tc.mu.Lock()
				tc.noPrefix = true // older UBN: the route does not exist
				tc.mu.Unlock()
				if opt.NoPrefixFallback {
					return nil, 0, err
				}
				return c.chunksByKeys(ctx, pub, keys, opt.Shared)
			}
			return nil, 0, err
		}
		var res struct {
			Items []struct {
				Key       string `json:"key"`
				Value     string `json:"value"`
				UpdatedAt int64  `json:"updatedAt"`
			} `json:"items"`
			Etag       string   `json:"etag"`
			Keys       []string `json:"keys"`
			Truncated  bool     `json:"truncated"`
			NextCursor string   `json:"nextCursor"`
		}
		if err := json.Unmarshal(raw, &res); err != nil {
			return nil, 0, err
		}
		if page == 0 {
			etag = res.Etag
		}
		if res.Keys != nil {
			allKeys, haveKeys = res.Keys, true
		}
		for _, it := range res.Items {
			var j struct {
				Items   []json.RawMessage `json:"items"`
				Updated int64             `json:"updated"`
			}
			_ = json.Unmarshal([]byte(it.Value), &j) // a broken chunk gives no rows
			fresh[it.Key] = topicChunk{rows: j.Items, at: it.UpdatedAt, updated: j.Updated}
		}
		if !res.Truncated || res.NextCursor == "" {
			break
		}
		cursor = res.NextCursor
	}
	chunks := fresh
	if cached != nil && haveKeys { // with since only changed chunks came: the rest stays from the cache
		chunks = map[string]topicChunk{}
		for _, k := range allKeys {
			if h, ok := fresh[k]; ok {
				chunks[k] = h
			} else if h, ok := cached.chunks[k]; ok {
				chunks[k] = h
			}
		}
	}
	var top int64
	for _, v := range chunks {
		if v.at > top {
			top = v.at
		}
	}
	ent := &topicEntry{etag: etag, chunks: chunks}
	if top > 0 {
		ent.since = top - 1
	}
	tc.mu.Lock()
	if tc.m == nil || len(tc.m) > 500 {
		tc.m = map[string]*topicEntry{}
	}
	tc.m[ck] = ent
	tc.mu.Unlock()
	return mergeChunks(chunks)
}

func (c *Client) chunksByKeys(ctx context.Context, pub string, keys []string, shared bool) ([]json.RawMessage, int64, error) {
	var rows []json.RawMessage
	var updated int64
	for _, k := range keys {
		var v string
		var err error
		if shared {
			var r struct {
				Value string `json:"value"`
			}
			_, err = c.Request(ctx, "GET", "/storage/shared/"+q(pub)+"/"+q(k), nil, &r, true)
			v = r.Value
		} else {
			v, err = c.GetPublicKey(ctx, pub, k)
		}
		if err != nil {
			return nil, 0, err
		}
		var j struct {
			Items   []json.RawMessage `json:"items"`
			Updated int64             `json:"updated"`
		}
		if json.Unmarshal([]byte(v), &j) == nil {
			rows = append(rows, j.Items...)
			if j.Updated > updated {
				updated = j.Updated
			}
		}
	}
	return rows, updated, nil
}

// mergeChunks joins chunks in order base, base.2, base.3... (numeric: base.10 goes after base.9).
func mergeChunks(chunks map[string]topicChunk) ([]json.RawMessage, int64, error) {
	ord := func(k string) int {
		if i := strings.LastIndexByte(k, '.'); i >= 0 {
			if n, err := strconv.Atoi(k[i+1:]); err == nil {
				return n
			}
		}
		return 0
	}
	ks := make([]string, 0, len(chunks))
	for k := range chunks {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(a, b int) bool {
		if oa, ob := ord(ks[a]), ord(ks[b]); oa != ob {
			return oa < ob
		}
		return ks[a] < ks[b]
	})
	var rows []json.RawMessage
	var updated int64
	for _, k := range ks {
		rows = append(rows, chunks[k].rows...)
		if chunks[k].updated > updated {
			updated = chunks[k].updated
		}
	}
	return rows, updated, nil
}
