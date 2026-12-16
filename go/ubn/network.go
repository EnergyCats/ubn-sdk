package ubn

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"
)

const (
	windowMin = 10
	activeTTL = 420    // 7 min: record of an active chat
	idleTTL   = 93_600 // 26 h: a quiet chat is announced once a day
)

// Stats is what the network sees about one chat.
type Stats struct {
	ChatID       string
	Activity     int     // 0–100
	RecentEvents float64 // last 10 minutes
	EventsToday  float64
	UsersToday   int // a count only; user ids never leave your bot
}

// NetworkOptions configure the plug-and-play layer.
type NetworkOptions struct {
	Options
	Level         int                        // 1: activity; 2: + eventsToday, usersToday; 3: + Data()
	Data          func(Stats) map[string]any // extra fields for a chat record
	Capability    string
	FlushEvery    time.Duration // default 60s
	ForgetAfter   time.Duration // default 7 days
	ChatTypes     []string      // default group, supergroup
	NeighborCache time.Duration // default 60s
	OnError       func(error)
	// SaveEvery limits how often changed chats are appended to the journal (default 5 min;
	// negative = after every flush). Stop, Left and SaveOnSignal always write at once.
	SaveEvery time.Duration
	// SaveOnSignal writes pending state when the process gets SIGINT or SIGTERM, then re-raises the
	// signal with the default action. Leave it off if the bot has its own signal.Notify: call Stop there.
	SaveOnSignal bool
}

// chatState holds the counters of one chat. Minutes live in a ring of windowMin cells, with no maps and no allocations.
type chatState struct {
	mk               [windowMin]int32   // minute (unix/60) in the cell, 0 means empty
	mv               [windowMin]float64 // weight of the events in this minute
	day              int64
	eventsToday      float64
	users            map[int64]struct{} // users of the day
	fresh            []int64            // users not in the journal yet
	lastEventAt      int64
	lastSentAt       int64
	lastSentActivity int
	lastSentTTL      int
	saved            bool    // true if the chat has not changed since its last journal line
	queued           bool    // the chat is already in pend, so do not add it again while the write is deferred
	calcRecent       float64 // the event sum calcActivity was computed for (so exp is not recalculated every time)
	calcActivity     int
}

// Network counts chat activity, announces the bot in UBN and answers "who else is here".
// Call Seen on every update; everything else happens in the background.
type Network struct {
	Client *Client
	o      NetworkOptions
	types  map[string]bool
	// the most common types skip the map lookup
	tGroup, tSuper, tPrivate, tChannel bool
	capJSON                            []byte // ready capability JSON, or nil
	ctx                                context.Context
	cancel                             context.CancelFunc
	wg                                 sync.WaitGroup

	// Lock order: fmu → jmu → mu → Client.mu. There is no disk or network work under mu.
	mu     sync.Mutex
	chats  map[int64]*chatState
	ncache map[int64]*ncacheEntry
	pend   []int64   // chats that need a journal line
	t0     time.Time // clock check: read wall time once a minute, use only the monotonic clock in between
	t0ns   int64

	fmu   sync.Mutex // one send at a time
	due   []dueChat
	fbuf  []byte
	fends []int

	jmu    sync.Mutex // one journal write at a time
	jfile  string     // "" means no journal (Persist "memory"/"off")
	jtmp   string
	jbuf   []byte
	jsize  int64     // current journal size
	jbase  int64     // size right after compaction
	jbad   bool      // the journal must be rewritten whole (corrupt line, write error, migration)
	legacy bool      // the main file still holds the old net:chats
	saved  time.Time // when the journal was last appended to from Flush
}

type ncacheEntry struct {
	at   time.Time
	list []Record
	wait chan struct{} // non-nil while a response is in flight, so others wait for it instead of sending their own request
}

type dueChat struct {
	id          int64
	s           *chatState
	recent      float64
	eventsToday float64
	usersToday  int
	activity    int
	ttl         int
}

const (
	legacyChatsKey = "net:chats"
	maxNeighbors   = 5000 // chats in the neighbors cache
	saveEvery      = 5 * time.Minute
	saveAfterPend  = 500_000 // this many changed chats are written without waiting for SaveEvery
	journalChunk   = 2000    // chats per pass under mu, so Seen does not wait between passes
)

// NewNetwork starts the background flusher. Call Stop before exit.
func NewNetwork(o NetworkOptions) *Network {
	if o.Level == 0 {
		o.Level = 1
	}
	if o.FlushEvery <= 0 {
		o.FlushEvery = time.Minute
	}
	if o.ForgetAfter <= 0 {
		o.ForgetAfter = 7 * 24 * time.Hour
	}
	if o.NeighborCache <= 0 {
		o.NeighborCache = time.Minute
	}
	if len(o.ChatTypes) == 0 {
		o.ChatTypes = []string{"group", "supergroup"}
	}
	if o.SaveEvery == 0 {
		o.SaveEvery = saveEvery
	}
	if o.OnError == nil {
		o.OnError = func(err error) { log.Println("[ubn]", err) }
	}
	n := &Network{Client: New(o.Options), o: o, types: map[string]bool{}, chats: map[int64]*chatState{}, ncache: map[int64]*ncacheEntry{}}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	for _, t := range o.ChatTypes {
		n.types[t] = true
	}
	n.tGroup, n.tSuper, n.tPrivate, n.tChannel = n.types["group"], n.types["supergroup"], n.types["private"], n.types["channel"]
	if o.Capability != "" {
		n.capJSON, _ = json.Marshal(o.Capability)
	}
	if c := n.Client; c.st != nil {
		// old format (all chats as one value in the main file), migrate it once
		c.mu.Lock()
		raw, ok := c.st.Extra[legacyChatsKey]
		c.mu.Unlock()
		if ok {
			readLegacy(raw, n.chats)
			n.legacy, n.jbad = true, c.file != ""
			if c.file == "" {
				n.dropLegacy()
			}
		}
		if c.file != "" {
			n.jfile = journalName(c.file)
			n.jtmp = tmpName(n.jfile)
			size, lines, clean := readJournal(n.jfile, n.chats)
			n.jsize, n.jbase = size, size
			if lines > len(n.chats) && lines > 0 { // the journal has outdated lines, so the live state is smaller than the file
				n.jbase = size * int64(len(n.chats)) / int64(lines)
			}
			if !clean {
				n.jbad = true
			}
			if n.jbad {
				n.persist(false)
			}
		}
	}
	n.saved = time.Now()
	if o.SaveOnSignal && n.jfile != "" {
		n.watchSignals()
	}
	n.wg.Add(1)
	go n.loop()
	return n
}

func (n *Network) dropLegacy() {
	c := n.Client
	c.mu.Lock()
	delete(c.st.Extra, legacyChatsKey)
	c.dirty = true
	c.mu.Unlock()
	n.legacy = false
	c.save(false)
}

func (n *Network) loop() {
	defer n.wg.Done()
	if sleepCtx(n.ctx, 5*time.Second) != nil { // first announce quickly, so reads unlock sooner
		return
	}
	t := time.NewTicker(n.o.FlushEvery)
	defer t.Stop()
	for {
		n.Flush(n.ctx)
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (n *Network) tracks(chatType string) bool {
	switch chatType {
	case "supergroup":
		return n.tSuper
	case "group":
		return n.tGroup
	case "private":
		return n.tPrivate
	case "channel":
		return n.tChannel
	}
	return n.types[chatType]
}

// nowLocked returns unix seconds. It is twice as cheap as time.Now(), reading one clock instead of two.
func (n *Network) nowLocked() int64 {
	d := time.Since(n.t0)
	if d > time.Minute || d < 0 {
		n.t0 = time.Now()
		n.t0ns, d = n.t0.UnixNano(), 0
	}
	return (n.t0ns + int64(d)) / int64(time.Second)
}

func (n *Network) bump(id, user int64, w float64) {
	if w != w || w > math.MaxFloat64 || w < -math.MaxFloat64 {
		return // NaN or Inf would corrupt the counters for good
	}
	now := n.nowLocked()
	s := n.chats[id]
	if s == nil {
		s = &chatState{lastSentActivity: -1}
		n.chats[id] = s
	}
	if day := now / 86400; s.day != day {
		s.day, s.eventsToday = day, 0
		clear(s.users)
		s.fresh = s.fresh[:0]
	}
	m := now / 60
	i := uint64(m) % windowMin // unsigned, so even a clock before 1970 stays inside the ring
	if int64(s.mk[i]) != m {
		s.mk[i], s.mv[i] = int32(m), 0
	}
	s.mv[i] += w
	s.eventsToday += w
	if user != 0 {
		if _, ok := s.users[user]; !ok {
			if s.users == nil {
				s.users = make(map[int64]struct{})
			}
			s.users[user] = struct{}{}
			s.fresh = append(s.fresh, user)
		}
	}
	s.lastEventAt = now
	s.saved = false
}

// calc returns the events of the last windowMin minutes and the activity (0–100).
func (s *chatState) calc(now int64) (recent float64, activity int) {
	m := now / 60
	for i := range s.mk {
		if int64(s.mk[i]) > m-windowMin {
			recent += s.mv[i]
		}
	}
	if recent <= 0 {
		return recent, 0
	}
	if recent != s.calcRecent {
		s.calcRecent, s.calcActivity = recent, int(math.Round(100*(1-math.Exp(-recent/30))))
	}
	return recent, s.calcActivity
}

func (n *Network) stats(id int64, s *chatState) Stats {
	now := time.Now().Unix()
	recent, activity := s.calc(now)
	st := Stats{ChatID: strconv.FormatInt(id, 10), RecentEvents: recent, Activity: activity}
	if s.day == now/86400 {
		st.EventsToday, st.UsersToday = s.eventsToday, len(s.users)
	}
	return st
}

// Seen records one update. chatType is Telegram's chat.type; userID may be 0.
func (n *Network) Seen(chatID int64, chatType string, userID int64) {
	if !n.tracks(chatType) {
		return
	}
	n.mu.Lock()
	n.bump(chatID, userID, 1)
	n.mu.Unlock()
}

// Left tells the network the bot was removed from a chat; its record is deleted at once.
func (n *Network) Left(chatID int64) {
	n.mu.Lock()
	_, known := n.chats[chatID]
	delete(n.chats, chatID)
	delete(n.ncache, chatID)
	if known {
		n.pend = append(n.pend, chatID)
	}
	n.mu.Unlock()
	if known {
		n.persist(false)
		id := strconv.FormatInt(chatID, 10)
		go func() { _ = n.Client.DeletePresence(context.Background(), []string{id}) }()
	}
}

// Flush sends what has accumulated right now.
func (n *Network) Flush(ctx context.Context) {
	n.fmu.Lock()
	defer n.fmu.Unlock()
	defer n.persistSoon()
	now := time.Now().Unix()
	day := now / 86400
	forget := int64(n.o.ForgetAfter / time.Second)
	due := n.due[:0]
	defer func() { clear(n.due[:cap(n.due)]) }() // do not hold forgotten chats until the next send
	n.mu.Lock()
	for id, s := range n.chats {
		if now-s.lastEventAt > forget {
			delete(n.chats, id)
			n.pend = append(n.pend, id)
			continue
		}
		recent, activity := s.calc(now)
		ttl := idleTTL
		if recent > 0 {
			ttl = activeTTL
		}
		// the same state was already announced and the entry will not expire soon (60% of TTL), so skip it
		if activity == s.lastSentActivity && ttl == s.lastSentTTL && (now-s.lastSentAt)*10 <= int64(s.lastSentTTL)*6 {
			continue
		}
		d := dueChat{id: id, s: s, recent: recent, activity: activity, ttl: ttl}
		if s.day == day {
			d.eventsToday, d.usersToday = s.eventsToday, len(s.users)
		}
		due = append(due, d)
	}
	n.mu.Unlock()
	n.due = due
	if len(due) == 0 {
		return
	}
	// build the entries' JSON outside mu, so Seen does not wait and Data() may use the network itself
	buf, ends := n.fbuf[:0], n.fends[:0]
	level := int64(n.o.Level)
	k := 0
	for i := range due {
		d := &due[i]
		start := len(buf)
		buf = append(buf, `{"chatId":"`...)
		buf = strconv.AppendInt(buf, d.id, 10)
		buf = append(buf, `","level":`...)
		buf = strconv.AppendInt(buf, level, 10)
		buf = append(buf, `,"data":`...)
		if n.o.Data == nil {
			buf = append(buf, `{"activity":`...)
			buf = strconv.AppendInt(buf, int64(d.activity), 10)
			if level >= 2 {
				buf = append(buf, `,"eventsToday":`...)
				buf = appendNum(buf, d.eventsToday)
			}
			buf = append(buf, `,"installed":true`...)
			if level >= 2 {
				buf = append(buf, `,"usersToday":`...)
				buf = strconv.AppendInt(buf, int64(d.usersToday), 10)
			}
			buf = append(buf, '}')
		} else {
			m := map[string]any{"installed": true, "activity": d.activity}
			if level >= 2 {
				m["eventsToday"], m["usersToday"] = d.eventsToday, d.usersToday
			}
			st := Stats{ChatID: strconv.FormatInt(d.id, 10), Activity: d.activity, RecentEvents: d.recent, EventsToday: d.eventsToday, UsersToday: d.usersToday}
			for key, v := range n.o.Data(st) {
				m[key] = v
			}
			raw, err := json.Marshal(m)
			if err != nil { // Data() returned something that cannot become JSON, so skip this chat
				n.o.OnError(err)
				buf = buf[:start]
				continue
			}
			buf = append(buf, raw...)
		}
		if n.capJSON != nil {
			buf = append(buf, `,"capability":`...)
			buf = append(buf, n.capJSON...)
		}
		buf = append(buf, `,"ttlSec":`...)
		buf = strconv.AppendInt(buf, int64(d.ttl), 10)
		buf = append(buf, '}')
		ends = append(ends, len(buf))
		due[k] = *d
		k++
	}
	due = due[:k]
	if cap(buf) <= 1<<20 { // do not keep the buffer from a one-off large send (startup, thousands of chats) forever
		n.fbuf, n.fends = buf, ends
	} else {
		n.fbuf, n.fends = nil, nil
	}
	if k == 0 {
		return
	}
	res, err := n.Client.putPresenceRaw(ctx, buf, ends, func(i int) string { return "presence:" + strconv.FormatInt(due[i].id, 10) })
	if err != nil {
		if ctx.Err() == nil {
			n.o.OnError(err)
		}
		return
	}
	var bad map[int64]struct{}
	if len(res.Failed) > 0 {
		bad = make(map[int64]struct{}, len(res.Failed))
		for _, f := range res.Failed {
			if id, e := strconv.ParseInt(f.ChatID, 10, 64); e == nil {
				bad[id] = struct{}{}
			}
		}
	}
	n.mu.Lock()
	for i := range due {
		d := &due[i]
		if _, failed := bad[d.id]; failed || n.chats[d.id] != d.s {
			continue // the server refused or the chat was removed in the meantime
		}
		d.s.lastSentAt, d.s.lastSentActivity, d.s.lastSentTTL = now, d.activity, d.ttl
		d.s.saved = false
		if !d.s.queued {
			d.s.queued = true
			n.pend = append(n.pend, d.id)
		}
	}
	n.mu.Unlock()
	if len(res.Failed) > 0 {
		raw, _ := json.Marshal(res.Failed[:min(5, len(res.Failed))])
		n.o.OnError(errors.New("presence failed: " + string(raw)))
	}
	n.Client.save(false)
}

// persistSoon writes after Flush, no more often than SaveEvery unless many changed chats piled up
// or the journal must be rewritten. Deferred chats stay in pend and go out with the next write or in Stop.
func (n *Network) persistSoon() {
	n.mu.Lock()
	wait := n.o.SaveEvery > 0 && time.Since(n.saved) < n.o.SaveEvery && len(n.pend) < saveAfterPend
	n.mu.Unlock()
	n.jmu.Lock()
	wait = wait && !n.jbad
	n.jmu.Unlock()
	if wait {
		return
	}
	n.saved = time.Now()
	n.persist(false)
}

// persist appends the changed chats (only those in pend) to the journal, or rewrites it whole
// when the journal is corrupt, when it is several times larger than the live state, and with full.
// Lines are built in pieces of journalChunk chats, and mu is released between pieces.
func (n *Network) persist(full bool) {
	n.jmu.Lock()
	defer n.jmu.Unlock()
	n.mu.Lock()
	if n.jfile == "" {
		n.pend = n.pend[:0]
		n.mu.Unlock()
		return
	}
	minute := time.Now().Unix() / 60
	if full && !n.jbad && n.jsize == n.jbase {
		// nothing was appended since compaction, so rewrite only if something changed
		full = len(n.pend) > 0
		for _, s := range n.chats {
			if full {
				break
			}
			full = !s.saved
		}
	}
	if full || n.jbad || n.jsize > 4*n.jbase+256<<10 {
		ids := make([]int64, 0, len(n.chats))
		for id := range n.chats {
			ids = append(ids, id)
		}
		n.pend = n.pend[:0]
		buf := make([]byte, 0, max(int(n.jbase), 64*len(ids)))
		for start := 0; start < len(ids); start += journalChunk {
			if start > 0 {
				n.mu.Unlock()
				runtime.Gosched()
				n.mu.Lock()
			}
			for _, id := range ids[start:min(start+journalChunk, len(ids))] {
				if s := n.chats[id]; s != nil { // a chat forgotten between pieces simply does not reach the file
					buf = appendChatLine(buf, id, s, minute, true)
					s.fresh, s.saved, s.queued = s.fresh[:0], true, false
				}
			}
		}
		n.mu.Unlock()
		if writeAtomic(n.jfile, n.jtmp, buf) != nil {
			n.jbad = true // disk unavailable, try again next time
			return
		}
		n.jsize, n.jbase, n.jbad = int64(len(buf)), int64(len(buf)), false
		if n.legacy {
			n.dropLegacy() // the chats are already in the journal, so remove the old value from the main file
		}
		return
	}
	pend := n.pend
	n.pend = nil // anything marked during the pauses between pieces goes out with the next write
	buf := n.jbuf[:0]
	for start := 0; start < len(pend); start += journalChunk {
		if start > 0 {
			n.mu.Unlock()
			runtime.Gosched()
			n.mu.Lock()
		}
		for _, id := range pend[start:min(start+journalChunk, len(pend))] {
			s := n.chats[id]
			if s == nil {
				buf = appendDelLine(buf, id)
				continue
			}
			s.queued = false
			if !s.saved {
				buf = appendChatLine(buf, id, s, minute, false)
				s.fresh, s.saved = s.fresh[:0], true
			}
		}
	}
	if n.pend == nil && cap(pend) <= 1<<16 {
		n.pend = pend[:0] // nobody added anything during the pause, so reuse the array
	}
	n.mu.Unlock()
	n.jbuf = buf
	if cap(buf) > 1<<20 {
		n.jbuf = nil
	}
	if len(buf) == 0 {
		return
	}
	if appendFile(n.jfile, buf) != nil {
		n.jbad = true // some lines were lost, so rewrite the journal whole next time
		return
	}
	n.jsize += int64(len(buf))
}

// watchSignals handles SIGINT/SIGTERM: it flushes the journal and the main file to disk, then re-raises the signal with its default action.
func (n *Network) watchSignals() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case sig := <-ch:
			n.persist(true)
			n.Client.save(true)
			signal.Stop(ch)
			p, err := os.FindProcess(os.Getpid())
			if err == nil {
				err = p.Signal(sig)
			}
			if err != nil { // Windows cannot re-raise SIGTERM: exit the way the default action would
				os.Exit(1)
			}
		case <-n.ctx.Done():
			signal.Stop(ch)
		}
	}()
}

// Stop flushes, saves state and stops background work.
func (n *Network) Stop() {
	n.cancel()
	n.wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	n.Flush(ctx)
	n.persist(true)
	n.Client.Close()
}

// Reset forgets chat statistics, the cache and the offline queue (the files too).
func (n *Network) Reset() {
	n.jmu.Lock()
	n.mu.Lock()
	n.chats = map[int64]*chatState{}
	n.ncache = map[int64]*ncacheEntry{}
	n.pend = n.pend[:0]
	n.mu.Unlock()
	if n.jfile != "" {
		_ = os.Remove(n.jfile)
	}
	n.jsize, n.jbase, n.jbad, n.legacy = 0, 0, false, false
	n.jmu.Unlock()
	n.Client.Reset()
}

// Chat is the network scoped to one chat.
type Chat struct {
	n       *Network
	id      int64
	tracked bool
}

// Chat returns the per-chat API. chatType "" means "supergroup".
func (n *Network) Chat(chatID int64, chatType string) *Chat {
	if chatType == "" {
		chatType = "supergroup"
	}
	return &Chat{n: n, id: chatID, tracked: n.tracks(chatType)}
}

// Neighbors lists other UBN agents in this chat. Empty for the first 1–2 minutes after the bot's first announce there.
// The returned slice is shared with the cache: do not modify it.
func (c *Chat) Neighbors(ctx context.Context) []Record {
	if !c.tracked {
		return nil
	}
	n := c.n
	n.mu.Lock()
	e := n.ncache[c.id]
	if e != nil && e.wait != nil {
		// this chat is already being queried, so wait for the same response
		wait := e.wait
		n.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil
		}
		n.mu.Lock()
		list := e.list
		n.mu.Unlock()
		return list
	}
	if e != nil && time.Since(e.at) < n.o.NeighborCache {
		list := e.list
		n.mu.Unlock()
		return list
	}
	if e == nil {
		if len(n.ncache) >= maxNeighbors {
			for k := range n.ncache {
				delete(n.ncache, k)
				break
			}
		}
		e = &ncacheEntry{}
		n.ncache[c.id] = e
	}
	wait := make(chan struct{})
	e.wait = wait
	n.mu.Unlock()

	id := strconv.FormatInt(c.id, 10)
	var list []Record
	chats, err := n.Client.GetPresence(ctx, []string{id})
	keep := true
	if err != nil {
		var ue *Error
		if ctx.Err() != nil {
			keep = false // the request was cancelled: this is not a response, so do not cache it
		} else if !(asError(err, &ue) && (ue.Code == "no_presence_in_chat" || ue.Code == "presence_not_matured" || ue.Code == "offline")) {
			n.o.OnError(err)
		}
	} else {
		list = chats[id]
	}
	n.mu.Lock()
	if keep {
		e.at, e.list = time.Now(), list
	}
	e.wait = nil
	n.mu.Unlock()
	close(wait)
	return list
}

// Has reports whether a specific partner agent is in this chat.
func (c *Chat) Has(ctx context.Context, publicID string) bool {
	for _, r := range c.Neighbors(ctx) {
		if r.AgentPublicID == publicID {
			return true
		}
	}
	return false
}

// Track adds weight to the chat's activity (a finished game may count as 5 messages).
func (c *Chat) Track(weight float64) {
	if !c.tracked {
		return
	}
	c.n.mu.Lock()
	c.n.bump(c.id, 0, weight)
	c.n.mu.Unlock()
}

// Stats returns what the network currently sees about this chat.
func (c *Chat) Stats() (Stats, bool) {
	c.n.mu.Lock()
	defer c.n.mu.Unlock()
	s := c.n.chats[c.id]
	if s == nil {
		return Stats{}, false
	}
	return c.n.stats(c.id, s), true
}
