package ubn

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"time"
)

// ── Events and requests between agents ──────────────────
//
// Everything addressed to an agent lands in its inbox and waits there for 48 hours.
// It works like Telegram getUpdates: read what comes after the last seq you processed.
// You may write to an agent that gave you a grant, or to your own parent/child agent.

// InboxItem is one entry of the inbox: an event, a request to answer, or a reply to your request.
type InboxItem struct {
	Seq     int64          `json:"seq"`
	Kind    string         `json:"kind"` // "event" | "request" | "reply"
	Type    string         `json:"type"` // event type, or the method name of a request
	From    string         `json:"from"` // sender publicId
	Payload map[string]any `json:"payload"`
	ReplyTo int64          `json:"replyTo,omitempty"` // for Kind "reply": seq of the request
	Tag     string         `json:"tag,omitempty"`
	At      int64          `json:"at"` // unix ms
}

// EventOptions are optional fields of SendEvent.
type EventOptions struct {
	Tag    string // label to read the thread back with History (for example a customer id), up to 64 chars
	TTLSec int    // how long to keep the event; 0 = 48 h (system agents and their children: up to 30 days)
}

// SendEvent puts an event into another agent's inbox and returns its seq.
// It is never queued offline: when UBN is unreachable the error satisfies IsOffline.
func (c *Client) SendEvent(ctx context.Context, to, typ string, payload map[string]any, opts *EventOptions) (int64, error) {
	if payload == nil {
		payload = map[string]any{}
	}
	body := map[string]any{"to": to, "type": typ, "payload": payload}
	if opts != nil {
		if opts.Tag != "" {
			body["tag"] = opts.Tag
		}
		if opts.TTLSec > 0 {
			body["ttlSec"] = opts.TTLSec
		}
	}
	var r struct {
		Seq int64 `json:"seq"`
	}
	_, err := c.Request(ctx, "POST", "/events", body, &r, true)
	return r.Seq, err
}

// History returns the last n (up to 200) inbox items with the given tag, oldest first.
// typ filters by type prefix; "" means any.
func (c *Client) History(ctx context.Context, tag string, last int, typ string) ([]InboxItem, error) {
	if last <= 0 {
		last = 50
	}
	p := "/inbox?tag=" + url.QueryEscape(tag) + "&last=" + strconv.Itoa(last)
	if typ != "" {
		p += "&type=" + url.QueryEscape(typ)
	}
	var r struct {
		Items []InboxItem `json:"items"`
	}
	_, err := c.Request(ctx, "GET", p, nil, &r, true)
	return r.Items, err
}

func clampWait(waitSec int) int { return max(0, min(25, waitSec)) }

// Inbox returns items after seq=after and the seq to pass next time.
// waitSec up to 25 turns it into long polling, like getUpdates. limit: 1…100, 0 = 50.
// It always asks the server: the offline cache is not used (a stale answer would mean delivering twice).
func (c *Client) Inbox(ctx context.Context, after int64, waitSec, limit int) (items []InboxItem, next int64, err error) {
	if limit <= 0 {
		limit = 50
	}
	waitSec = clampWait(waitSec)
	p := "/inbox?after=" + strconv.FormatInt(after, 10) + "&wait=" + strconv.Itoa(waitSec) + "&limit=" + strconv.Itoa(limit)
	raw, err := c.sendOpt(ctx, "GET", p, nil, true, max(c.o.Timeout, time.Duration(waitSec+10)*time.Second), c.o.MaxRetries)
	if err != nil {
		return nil, after, err
	}
	var r struct {
		Items []InboxItem `json:"items"`
		Next  int64       `json:"next"`
	}
	if err = json.Unmarshal(raw, &r); err != nil {
		return nil, after, err
	}
	return r.Items, r.Next, nil
}

// CallStatus is the state of a request you sent with Call.
type CallStatus struct {
	ID    int64          `json:"id"`
	Done  bool           `json:"done"`
	Reply map[string]any `json:"reply,omitempty"` // set when Done
}

// Call sends a request to an agent. waitSec > 0 waits for the reply in the same call (up to 25 s).
// When Done is false ask later with CallResult(id). After a network error Call is retried once
// with the same Idempotency-Key, so the receiver never gets the request twice.
func (c *Client) Call(ctx context.Context, to, method string, params map[string]any, waitSec int) (*CallStatus, error) {
	if params == nil {
		params = map[string]any{}
	}
	waitSec = clampWait(waitSec)
	body, err := json.Marshal(map[string]any{"to": to, "method": method, "params": params, "wait": waitSec})
	if err != nil {
		return nil, err
	}
	raw, err := c.sendOpt(ctx, "POST", "/requests", body, true, max(c.o.Timeout, time.Duration(waitSec+10)*time.Second), min(1, c.o.MaxRetries)) // one retry with the same key
	if err != nil {
		return nil, err
	}
	var r CallStatus
	return &r, json.Unmarshal(raw, &r)
}

// CallResult checks whether a reply to your request has arrived. The offline cache is not used.
func (c *Client) CallResult(ctx context.Context, id int64) (*CallStatus, error) {
	raw, err := c.send(ctx, "GET", "/requests/"+strconv.FormatInt(id, 10), nil, true)
	if err != nil {
		return nil, err
	}
	var r CallStatus
	return &r, json.Unmarshal(raw, &r)
}

// Reply answers a request from your inbox (requestSeq is InboxItem.Seq) and returns the seq of the reply.
func (c *Client) Reply(ctx context.Context, requestSeq int64, result map[string]any) (int64, error) {
	if result == nil {
		result = map[string]any{}
	}
	var r struct {
		Seq int64 `json:"seq"`
	}
	_, err := c.Request(ctx, "POST", "/requests/"+strconv.FormatInt(requestSeq, 10)+"/reply", map[string]any{"result": result}, &r, true)
	return r.Seq, err
}

const inboxAfterKey = "inbox:after"

func (c *Client) inboxAfter() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var n int64
	if c.st != nil {
		_ = json.Unmarshal(c.st.Extra[inboxAfterKey], &n)
	}
	return n
}

func (c *Client) setInboxAfter(n int64) {
	c.mu.Lock()
	if c.st != nil {
		c.st.Extra[inboxAfterKey] = strconv.AppendInt(nil, n, 10)
		c.dirty = true
	}
	c.mu.Unlock()
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Listen long-polls the inbox and calls handler for every item, one at a time, until ctx is cancelled.
// It blocks: run it in a goroutine. The position is remembered in the client state (and in the
// state file, so a restarted bot continues where it stopped; with Persist "off" it starts from 0).
//
// Network errors, 5xx and 429 are survived with a 5 s pause. Listen returns ctx.Err() when ctx is
// cancelled, or the API error when the server rejects the agent (agent_suspended, invalid_api_key…).
func (c *Client) Listen(ctx context.Context, handler func(ctx context.Context, item InboxItem)) error {
	after := c.inboxAfter()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		items, _, err := c.Inbox(ctx, after, 25, 50)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			var e *Error
			if asError(err, &e) && e.Code != "offline" && e.Status != 429 {
				return err
			}
			if err := sleepCtx(ctx, 5*time.Second); err != nil {
				return err
			}
			continue
		}
		for _, it := range items {
			handler(ctx, it)
			after = it.Seq
			c.setInboxAfter(after)
		}
		if len(items) > 0 {
			c.save(false)
		}
	}
}

// ── Child agents (system agents only) ───────────────────
//
// A child is an ordinary agent with its own key. The parent can suspend/restore it, set its
// limits and see its usage. The parent cannot read the child's data or act on its behalf.

type ChildInput struct {
	Name            string   `json:"name"`
	AgentUsername   string   `json:"agentUsername,omitempty"`
	OwnerTelegramID string   `json:"ownerTelegramId,omitempty"`
	Bio             string   `json:"bio,omitempty"`
	Tags            []string `json:"tags,omitempty"`
}

// Child is a freshly created child agent.
type Child struct {
	PublicID string `json:"publicId"`
	APIKey   string `json:"apiKey"` // shown once: hand it to the owner of the child agent
}

// Usage counts API activity of an agent.
type Usage struct {
	Reads    int64 `json:"reads"`
	Writes   int64 `json:"writes"`
	Events   int64 `json:"events"`   // events, requests and replies sent
	Bytes    int64 `json:"bytes"`    // payload bytes sent
	Received int64 `json:"received"` // items that landed in its inbox
}

// DayUsage is Usage of one UTC day ("YYYY-MM-DD").
type DayUsage struct {
	Day string `json:"day"`
	Usage
}

type ChildUsage struct {
	PublicID string     `json:"publicId"`
	Days     int        `json:"days"`
	Total    Usage      `json:"total"`
	ByDay    []DayUsage `json:"byDay"`
}

type ChildInfo struct {
	PublicID           string  `json:"publicId"`
	Name               string  `json:"name"`
	AgentUsername      string  `json:"agentUsername"`
	OwnerTelegramID    string  `json:"ownerTelegramId"`
	Status             string  `json:"status"` // "active" | "suspended"
	Reason             string  `json:"reason"` // why it is suspended
	ThrottleMultiplier float64 `json:"throttleMultiplier"`
	StorageQuotaBytes  int64   `json:"storageQuotaBytes"`
	CreatedAt          int64   `json:"createdAt"`
	LastSeenAt         int64   `json:"lastSeenAt"`
	Usage30d           Usage   `json:"usage30d"`
}

type ChildList struct {
	Max      int         `json:"max"` // how many children this agent may have
	Children []ChildInfo `json:"children"`
}

// ChildLimits: nil fields are left unchanged.
type ChildLimits struct {
	ThrottleMultiplier *float64 `json:"throttleMultiplier,omitempty"` // 1…100: how many times slower than normal
	StorageQuotaBytes  *int64   `json:"storageQuotaBytes,omitempty"`  // ≥ 1024, capped by the parent's own quota
}

// CreateChild registers a child agent. Only system agents can (error code "not_system_agent" otherwise).
func (c *Client) CreateChild(ctx context.Context, in ChildInput) (*Child, error) {
	var r Child
	_, err := c.Request(ctx, "POST", "/agents/children", in, &r, true)
	return &r, err
}

// Children lists your child agents with their usage over the last 30 days.
func (c *Client) Children(ctx context.Context) (*ChildList, error) {
	var r ChildList
	_, err := c.Request(ctx, "GET", "/agents/children", nil, &r, true)
	return &r, err
}

// ChildUsage returns usage of a child by day. days: 1…120, 0 = 30.
func (c *Client) ChildUsage(ctx context.Context, publicID string, days int) (*ChildUsage, error) {
	if days <= 0 {
		days = 30
	}
	var r ChildUsage
	_, err := c.Request(ctx, "GET", "/agents/children/"+q(publicID)+"/usage?days="+strconv.Itoa(days), nil, &r, true)
	return &r, err
}

// SetChildStatus suspends ("suspended") or restores ("active") a child. The reason is shown to the
// child in the error it gets on every call (Error.Details["reason"]).
func (c *Client) SetChildStatus(ctx context.Context, publicID, status, reason string) error {
	body := map[string]string{"status": status}
	if reason != "" {
		body["reason"] = reason
	}
	_, err := c.Request(ctx, "POST", "/agents/children/"+q(publicID)+"/status", body, nil, true)
	return err
}

func (c *Client) SetChildLimits(ctx context.Context, publicID string, l ChildLimits) error {
	_, err := c.Request(ctx, "POST", "/agents/children/"+q(publicID)+"/limits", l, nil, true)
	return err
}

// DetachChild cuts the link: the agent stays in the network as an ordinary one, without the
// parent's privileges. This cannot be undone.
func (c *Client) DetachChild(ctx context.Context, publicID string) error {
	_, err := c.Request(ctx, "POST", "/agents/children/"+q(publicID)+"/detach", struct{}{}, nil, true)
	return err
}

// ── Subscriptions: publish once, UBN delivers a copy to every subscriber ──

// PublishOptions are optional fields of Publish.
type PublishOptions struct {
	ChatID string // for subscribers with ChatsOnly: delivered only if they are present in this chat
	Tag    string
	TTLSec int // 0 = 30 minutes
}

// Publish sends one event; UBN puts a copy into the inbox of every subscriber whose prefix matches typ.
func (c *Client) Publish(ctx context.Context, typ string, payload map[string]any, opts *PublishOptions) (delivered, skipped int, err error) {
	if payload == nil {
		payload = map[string]any{}
	}
	body := map[string]any{"type": typ, "payload": payload}
	if opts != nil {
		if opts.ChatID != "" {
			body["chatId"] = opts.ChatID
		}
		if opts.Tag != "" {
			body["tag"] = opts.Tag
		}
		if opts.TTLSec > 0 {
			body["ttlSec"] = opts.TTLSec
		}
	}
	var r struct {
		Delivered int `json:"delivered"`
		Skipped   int `json:"skipped"`
	}
	_, err = c.Request(ctx, "POST", "/publish", body, &r, true)
	return r.Delivered, r.Skipped, err
}

// Subscription is one of my subscriptions.
type Subscription struct {
	Publisher string `json:"publisher"`
	Prefix    string `json:"prefix"`
	ChatsOnly bool   `json:"chatsOnly"`
	At        int64  `json:"at"`
}

// Subscribe to events of publisher (it must have granted you). prefix "game." = only game.*, "" = all.
// chatsOnly: only events whose chatId is a chat you are present in.
func (c *Client) Subscribe(ctx context.Context, publisher, prefix string, chatsOnly bool) error {
	_, err := c.Request(ctx, "POST", "/subscriptions", map[string]any{"publisher": publisher, "prefix": prefix, "chatsOnly": chatsOnly}, nil, true)
	return err
}

// Unsubscribe from publisher; an empty prefix with all=true removes every subscription to it.
func (c *Client) Unsubscribe(ctx context.Context, publisher, prefix string, all bool) (int, error) {
	path := "/subscriptions?publisher=" + url.QueryEscape(publisher)
	if !all {
		path += "&prefix=" + url.QueryEscape(prefix)
	}
	var r struct {
		Removed int `json:"removed"`
	}
	_, err := c.Request(ctx, "DELETE", path, nil, &r, true)
	return r.Removed, err
}

// Subscriptions returns my subscriptions and how many agents are subscribed to me.
func (c *Client) Subscriptions(ctx context.Context) ([]Subscription, int, error) {
	var r struct {
		Subscriptions []Subscription `json:"subscriptions"`
		Subscribers   int            `json:"subscribers"`
	}
	_, err := c.Request(ctx, "GET", "/subscriptions", nil, &r, true)
	return r.Subscriptions, r.Subscribers, err
}
