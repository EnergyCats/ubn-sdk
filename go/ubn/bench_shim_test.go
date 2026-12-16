package ubn

import (
	"os"
	"time"
)

var (
	benchTotal int64
	benchMod   [2]int64
	benchSize  [2]int64
)

func benchMarkDue(n *Network, ids []int64) {
	n.mu.Lock()
	for _, id := range ids {
		if s := n.chats[id]; s != nil {
			s.lastSentActivity = -1
		}
	}
	n.mu.Unlock()
}

// benchWritten counts the bytes written to disk. The main file is written whole, the journal is appended to or (on compaction) written whole.
func benchWritten(n *Network) int64 {
	for i, f := range [2]string{n.Client.file, n.jfile} {
		st, err := os.Stat(f)
		if err != nil || st.ModTime().UnixNano() == benchMod[i] {
			continue
		}
		if i == 1 && st.Size() > benchSize[i] {
			benchTotal += st.Size() - benchSize[i]
		} else {
			benchTotal += st.Size()
		}
		benchMod[i], benchSize[i] = st.ModTime().UnixNano(), st.Size()
	}
	return benchTotal
}

func benchSaveAll(n *Network) {
	n.jmu.Lock()
	n.jbad = true
	n.jmu.Unlock()
	n.persist(true)
}

func benchSerialize(n *Network) {
	minute := time.Now().Unix() / 60
	n.mu.Lock()
	buf := make([]byte, 0, max(int(n.jbase), 64*len(n.chats)))
	for id, s := range n.chats {
		buf = appendChatLine(buf, id, s, minute, true)
	}
	n.mu.Unlock()
}
