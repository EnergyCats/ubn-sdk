package ubn

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

// okTransport replies without a network, so only the SDK's own work is measured.
type okTransport struct{}

func (okTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}
	body := []byte(`{"ok":true,"updated":50,"failed":[]}`)
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: r}, nil
}

const benchChats, benchUsers = 5000, 50

func benchID(i int) int64 { return -1001000000000 - int64(i) }

func benchNet(tb testing.TB, level int) *Network {
	n := NewNetwork(NetworkOptions{Level: level, FlushEvery: time.Hour, Options: Options{
		APIKey: "k", BaseURL: "http://ubn.test", Persist: filepath.Join(tb.TempDir(), "state.json"),
		WritePerSec: 1e9, ReadPerSec: 1e9, RetryQueue: time.Hour, HTTP: &http.Client{Transport: okTransport{}}}})
	for i := 0; i < benchChats; i++ {
		for u := 1; u <= benchUsers; u++ {
			n.Seen(benchID(i), "supergroup", int64(100000+i*7+u))
		}
	}
	n.Flush(context.Background())
	return n
}

func BenchmarkSeen(b *testing.B) {
	n := benchNet(b, 2)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := i % benchChats
		n.Seen(benchID(c), "supergroup", int64(100000+c*7+1+i%benchUsers))
	}
}

func BenchmarkSeenSkipped(b *testing.B) {
	n := benchNet(b, 2)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n.Seen(int64(i), "private", int64(i))
	}
}

func BenchmarkSeenParallel(b *testing.B) {
	n := benchNet(b, 2)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			c := i % benchChats
			n.Seen(benchID(c), "supergroup", int64(100000+c*7+1+i%benchUsers))
		}
	})
}

// All 5000 chats due for sending: 100 batches of 50, plus saving.
func BenchmarkFlushAll5000(b *testing.B) {
	n := benchNet(b, 2)
	all := make([]int64, benchChats)
	for i := range all {
		all[i] = benchID(i)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	var written int64
	for i := 0; i < b.N; i++ {
		benchMarkDue(n, all)
		before := benchWritten(n)
		n.Flush(ctx)
		written += benchWritten(n) - before
	}
	b.ReportMetric(float64(written)/float64(b.N), "disk-B/op")
}

// A typical minute for a large bot: 500 of 5000 chats changed (each with 20 events and one new user).
func BenchmarkFlushMinute500of5000(b *testing.B) {
	n := benchNet(b, 2)
	ids := make([]int64, 500)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	var written int64
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		for j := range ids {
			c := (i*500 + j) % benchChats
			ids[j] = benchID(c)
			for e := 0; e < 19; e++ {
				n.Seen(ids[j], "supergroup", int64(100000+c*7+1+e))
			}
			n.Seen(ids[j], "supergroup", int64(900000000+i*500+j))
		}
		benchMarkDue(n, ids)
		before := benchWritten(n)
		b.StartTimer()
		n.Flush(ctx)
		written += benchWritten(n) - before
	}
	b.ReportMetric(float64(written)/float64(b.N), "disk-B/op")
}

// A minute when nothing changed: there is nothing to send.
func BenchmarkFlushIdle5000(b *testing.B) {
	n := benchNet(b, 2)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n.Flush(ctx)
	}
}

// Save the state of all 5000 chats whole (before: every minute, now: only on compaction and Stop).
func BenchmarkSaveAll5000(b *testing.B) {
	n := benchNet(b, 2)
	b.ReportAllocs()
	b.ResetTimer()
	var written int64
	for i := 0; i < b.N; i++ {
		before := benchWritten(n)
		benchSaveAll(n)
		written += benchWritten(n) - before
	}
	b.ReportMetric(float64(written)/float64(b.N), "disk-B/op")
}

// The same without the disk: serialization only.
func BenchmarkSerializeAll5000(b *testing.B) {
	n := benchNet(b, 2)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchSerialize(n)
	}
}
