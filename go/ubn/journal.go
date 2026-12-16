package ubn

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"strconv"
	"strings"
)

// Chat journal: the file <state name without .json>.chats.jsonl sits next to the main file and is append-only.
// One line is one changed chat. The last line for a chat wins, and the day's users accumulate
// (a line carries only the new ones). {"id":…,"del":true} means the chat was forgotten. A truncated last line (a crash during
// a write) is ignored. When the journal is several times larger than the live state, it is rewritten whole.

// journalName: ".ubn-cache.json" → ".ubn-cache.chats.jsonl".
func journalName(file string) string {
	return strings.TrimSuffix(file, ".json") + ".chats.jsonl"
}

type journalLine struct {
	ID  *int64    `json:"id"`
	Del bool      `json:"del"`
	LE  int64     `json:"le"` // lastEventAt
	LS  int64     `json:"ls"` // lastSentAt
	LA  int       `json:"la"` // lastSentActivity
	LT  int       `json:"lt"` // lastSentTTL
	D   int64     `json:"d"`  // day
	E   float64   `json:"e"`  // eventsToday
	M   []float64 `json:"m"`  // minute, weight, minute, weight…
	U   []int64   `json:"u"`  // new users of the day
}

// appendNum writes a number as JSON. Integers have no decimal point, and NaN/Inf cannot occur.
func appendNum(b []byte, f float64) []byte {
	if f != f {
		f = 0
	} else if f > math.MaxFloat64 {
		f = math.MaxFloat64
	} else if f < -math.MaxFloat64 {
		f = -math.MaxFloat64
	}
	a := math.Abs(f)
	if a < 1e15 && f == math.Trunc(f) {
		return strconv.AppendInt(b, int64(f), 10)
	}
	if a < 1e-6 || a >= 1e21 {
		return strconv.AppendFloat(b, f, 'e', -1, 64)
	}
	return strconv.AppendFloat(b, f, 'f', -1, 64)
}

// appendChatLine builds the journal line for a chat. With all set it holds every user of the day (compaction), otherwise only the new ones.
func appendChatLine(b []byte, id int64, s *chatState, minute int64, all bool) []byte {
	b = append(b, `{"id":`...)
	b = strconv.AppendInt(b, id, 10)
	b = append(b, `,"le":`...)
	b = strconv.AppendInt(b, s.lastEventAt, 10)
	b = append(b, `,"ls":`...)
	b = strconv.AppendInt(b, s.lastSentAt, 10)
	b = append(b, `,"la":`...)
	b = strconv.AppendInt(b, int64(s.lastSentActivity), 10)
	b = append(b, `,"lt":`...)
	b = strconv.AppendInt(b, int64(s.lastSentTTL), 10)
	b = append(b, `,"d":`...)
	b = strconv.AppendInt(b, s.day, 10)
	b = append(b, `,"e":`...)
	b = appendNum(b, s.eventsToday)
	first := true
	for i := range s.mk {
		k := int64(s.mk[i])
		if k <= minute-windowMin || s.mv[i] == 0 {
			continue
		}
		if first {
			b = append(b, `,"m":[`...)
			first = false
		} else {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, k, 10)
		b = append(b, ',')
		b = appendNum(b, s.mv[i])
	}
	if !first {
		b = append(b, ']')
	}
	if all {
		if len(s.users) > 0 {
			b = append(b, `,"u":[`...)
			for u := range s.users {
				b = strconv.AppendInt(b, u, 10)
				b = append(b, ',')
			}
			b[len(b)-1] = ']'
		}
	} else if len(s.fresh) > 0 {
		b = append(b, `,"u":[`...)
		for _, u := range s.fresh {
			b = strconv.AppendInt(b, u, 10)
			b = append(b, ',')
		}
		b[len(b)-1] = ']'
	}
	return append(b, '}', '\n')
}

func appendDelLine(b []byte, id int64) []byte {
	b = append(b, `{"id":`...)
	b = strconv.AppendInt(b, id, 10)
	return append(b, `,"del":true}`+"\n"...)
}

// applyLine applies a journal line to the in-memory state.
func applyLine(chats map[int64]*chatState, l *journalLine) {
	id := *l.ID
	if l.Del {
		delete(chats, id)
		return
	}
	s := chats[id]
	if s == nil {
		s = &chatState{}
		chats[id] = s
	}
	if s.day != l.D {
		clear(s.users)
	}
	s.lastEventAt, s.lastSentAt, s.lastSentActivity, s.lastSentTTL = l.LE, l.LS, l.LA, l.LT
	s.day, s.eventsToday = l.D, l.E
	s.mk, s.mv = [windowMin]int32{}, [windowMin]float64{}
	for i := 0; i+1 < len(l.M); i += 2 {
		if m := int64(l.M[i]); m > 0 && m <= math.MaxInt32 && int32(m) >= s.mk[m%windowMin] {
			s.mk[m%windowMin], s.mv[m%windowMin] = int32(m), l.M[i+1]
		}
	}
	if len(l.U) > 0 {
		if s.users == nil {
			s.users = make(map[int64]struct{}, len(l.U))
		}
		for _, u := range l.U {
			s.users[u] = struct{}{}
		}
	}
	s.saved = true
}

// readJournal reads the journal into chats. size is the file size, lines is how many lines it has,
// and clean=false means a corrupt line was found or the file does not end with a newline (the journal should be rewritten).
func readJournal(file string, chats map[int64]*chatState) (size int64, lines int, clean bool) {
	raw, err := os.ReadFile(file)
	if err != nil || len(raw) == 0 {
		return 0, 0, true
	}
	clean = raw[len(raw)-1] == '\n'
	var l journalLine
	for rest := raw; len(rest) > 0; {
		line := rest
		if i := bytes.IndexByte(rest, '\n'); i >= 0 {
			line, rest = rest[:i], rest[i+1:]
		} else {
			rest = nil
		}
		if len(line) == 0 {
			continue
		}
		lines++
		l = journalLine{M: l.M[:0], U: l.U[:0]}
		if json.Unmarshal(line, &l) != nil || l.ID == nil {
			clean = false // skip a truncated or corrupt line
			continue
		}
		applyLine(chats, &l)
	}
	return int64(len(raw)), lines, clean
}

// legacyChat is a chat in the old format (all chats stored as one extra["net:chats"] value in the main file).
type legacyChat struct {
	Minutes          map[int64]float64 `json:"minutes"`
	Day              int64             `json:"day"`
	EventsToday      float64           `json:"eventsToday"`
	Users            map[int64]bool    `json:"users"`
	LastEventAt      int64             `json:"lastEventAt"`
	LastSentAt       int64             `json:"lastSentAt"`
	LastSentActivity int               `json:"lastSentActivity"`
	LastSentTTL      int               `json:"lastSentTtl"`
}

func readLegacy(raw []byte, chats map[int64]*chatState) {
	var old map[string]*legacyChat
	if json.Unmarshal(raw, &old) != nil {
		return
	}
	for k, o := range old {
		id, err := strconv.ParseInt(k, 10, 64)
		if err != nil || o == nil {
			continue
		}
		s := &chatState{day: o.Day, eventsToday: o.EventsToday, lastEventAt: o.LastEventAt, lastSentAt: o.LastSentAt,
			lastSentActivity: o.LastSentActivity, lastSentTTL: o.LastSentTTL}
		for m, v := range o.Minutes {
			if m > 0 && m <= math.MaxInt32 && int32(m) >= s.mk[m%windowMin] {
				s.mk[m%windowMin], s.mv[m%windowMin] = int32(m), v
			}
		}
		if len(o.Users) > 0 {
			s.users = make(map[int64]struct{}, len(o.Users))
			for u := range o.Users {
				s.users[u] = struct{}{}
			}
		}
		chats[id] = s
	}
}

// appendFile appends buf to the end of the file in a single write.
func appendFile(file string, buf []byte) error {
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(buf)
	if e := f.Close(); err == nil {
		err = e
	}
	return err
}
