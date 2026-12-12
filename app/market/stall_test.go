package market

import (
	"log/slog"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// slowEngine is an onTick that, once armed, holds the next call for hold, as
// the engine does while its queue is full: the stream's reader waits in it.
type slowEngine struct {
	hold    time.Duration
	armed   atomic.Bool
	blocked chan struct{} // closed when the held call starts
}

func newSlowEngine(hold time.Duration) *slowEngine {
	return &slowEngine{hold: hold, blocked: make(chan struct{})}
}

func (e *slowEngine) onTick(string, float64, time.Time, time.Time) {
	if e.armed.CompareAndSwap(true, false) {
		close(e.blocked)
		time.Sleep(e.hold)
	}
}

// holdNext makes the next tick wait, and returns once the reader is in it.
func (e *slowEngine) holdNext(t *testing.T) {
	t.Helper()
	e.armed.Store(true)
	select {
	case <-e.blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("no tick came to hold")
	}
}

// The engine makes the stream's reader wait while its queue is full, as in a
// mass delete. Replies sit unread meanwhile, which is not Twelve Data's
// silence: the wait for a subscribe's reply does not count that time.
func TestStreamReplyWaitSkipsTheEnginesHold(t *testing.T) {
	fake := &subscribeServer{
		reply:  func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} },
		beat:   answerHeartbeats,
		prices: keepSending("A"),
	}
	srv := httptest.NewServer(fake)
	eng := newSlowEngine(time.Second)
	var st statusLog
	var logs logBuffer
	s := NewStream(wsURL(srv), "KEY", eng.onTick, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.eventGap, s.replyTimeout, s.unansweredWait = 10*time.Millisecond, 200*time.Millisecond, 50*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	eng.holdNext(t)
	s.Subscribe("B") // answered at once, but read only after the hold
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	if l := fake.life(); len(l) != 1 || !l[0].closed.IsZero() {
		t.Fatalf("connections %+v, want the first one still open: the reader waited on the engine, Twelve Data did not stall\nlog = %s", l, logs.String())
	}
}

// Twelve Data reads a client's events in order. Busy, as in a mass delete, it
// can take seconds to answer a subscribe, and the heartbeat probe behind it
// waits too, while prices keep coming. A reconnect then (seen 2026-12-13,
// 9 ms after the last price) asks for every symbol again on a full key.
// Prices after the probe show the connection is alive: the stream waits on.
func TestStreamWaitsForASlowReplyWhilePricesCome(t *testing.T) {
	answered := make(chan struct{}) // closed as B's reply goes out
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string {
			if conn == 0 && symbols == "B" {
				time.Sleep(700 * time.Millisecond)
				close(answered)
			}
			return []string{subscribeOK(symbols)}
		},
		beat: func(conn int) []string {
			<-answered // behind the subscribe
			return answerHeartbeats(conn)
		},
		prices: keepSending("A"),
	}
	srv := httptest.NewServer(fake)
	var st statusLog
	var logs logBuffer
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.eventGap, s.replyTimeout, s.unansweredWait = 10*time.Millisecond, 200*time.Millisecond, 50*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	s.Subscribe("B")
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	if l := fake.life(); len(l) != 1 || !l[0].closed.IsZero() {
		t.Fatalf("connections %+v, want the first one still open: its prices kept coming, so it was alive\nlog = %s", l, logs.String())
	}
}

// Prices buy a late reply time, up to maxReplyWait: a subscribe that never
// gets a reply on a connection whose prices still come is given up then,
// even while the heartbeat check has not ended the connection yet.
func TestStreamGivesUpOnASubscribeAfterMaxReplyWaitWhilePricesCome(t *testing.T) {
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string {
			if conn == 0 && symbols == "B" {
				return nil
			}
			return []string{subscribeOK(symbols)}
		},
		prices: keepSending("A"),
	}
	srv := httptest.NewServer(fake)
	var st statusLog
	var logs logBuffer
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.eventGap, s.replyTimeout, s.maxReplyWait, s.unansweredWait =
		10*time.Millisecond, 100*time.Millisecond, 600*time.Millisecond, 50*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	s.Subscribe("B")
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	fake.mu.Lock()
	asked := fake.events[0][1].at
	fake.mu.Unlock()
	if waited := fake.life()[1].opened.Sub(asked); waited < 550*time.Millisecond {
		t.Fatalf("reconnected %v after the subscribe, want maxReplyWait (600ms) first: prices still came", waited)
	}
	if l := logs.String(); !strings.Contains(l, "no reply to subscribe B within 600ms") {
		t.Fatalf("log = %s\nwant a warning that the subscribe for B got no reply within 600ms", l)
	}
}

// Heartbeat replies sit unread too while the reader waits on the engine: the
// heartbeat check does not count that time either.
func TestStreamHeartbeatCheckSkipsTheEnginesHold(t *testing.T) {
	fake := &subscribeServer{
		reply:  func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} },
		beat:   answerHeartbeats,
		prices: keepSending("A"),
	}
	srv := httptest.NewServer(fake)
	eng := newSlowEngine(time.Second)
	var st statusLog
	var logs logBuffer
	s := NewStream(wsURL(srv), "KEY", eng.onTick, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.heartbeat, s.heartbeatTimeout, s.unansweredWait = 20*time.Millisecond, 300*time.Millisecond, 50*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	eng.holdNext(t)
	time.Sleep(1300 * time.Millisecond) // the hold, then time for the check to run
	if l := fake.life(); len(l) != 1 || !l[0].closed.IsZero() {
		t.Fatalf("connections %+v, want the first one still open: the reader waited on the engine, Twelve Data did not stall\nlog = %s", l, logs.String())
	}
}

// Twelve Data reads a client's events in order, and an unsubscribe can take a
// while, so the reply to a heartbeat probe can come late, behind them. Each
// unsubscribe-status shows the connection is alive.
func TestStreamTakesAnUnsubscribeReplyAsLife(t *testing.T) {
	fake := &subscribeServer{
		reply: func(_ int, symbols string) []string { return []string{subscribeOK(symbols)} },
		unsub: func(_ int, symbols string) []string {
			time.Sleep(150 * time.Millisecond) // the server reads nothing else meanwhile
			return []string{`{"event":"unsubscribe-status","status":"ok","success":[{"symbol":"` + symbols + `"}],"fails":[]}`}
		},
		beat: answerHeartbeats,
	}
	srv := httptest.NewServer(fake)
	var st statusLog
	var logs logBuffer
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.eventGap, s.replyTimeout, s.chunk, s.unansweredWait = 10*time.Millisecond, 200*time.Millisecond, 1, 50*time.Millisecond
	s.Subscribe("A", "X1", "X2", "X3", "X4")
	startStream(t, srv, s)
	waitFor(t, "X4 taken", func() bool { return st.is("X4", true) })
	s.Unsubscribe("X1", "X2", "X3", "X4")
	s.Subscribe("B") // Twelve Data reads it after the 4 unsubscribes: about 600 ms later
	waitFor(t, "B taken", func() bool { return st.is("B", true) })
	if l := fake.life(); len(l) != 1 || !l[0].closed.IsZero() {
		t.Fatalf("connections %+v, want the first one still open: unsubscribe replies kept coming, so it was alive\nlog = %s", l, logs.String())
	}
}

// When a connection ends, the log says how long ago its last message came: a
// connection that stops answering while its prices still come differs from
// one that went silent.
func TestStreamDisconnectLogSaysWhenTheLastMessageCame(t *testing.T) {
	var stalled atomic.Bool // connection 0 answers nothing from subscribe B on
	fake := &subscribeServer{
		reply: func(conn int, symbols string) []string {
			if conn == 0 && symbols != "A" {
				stalled.Store(true)
				return nil
			}
			return []string{subscribeOK(symbols)}
		},
		beat: func(conn int) []string {
			if conn == 0 && stalled.Load() {
				return nil
			}
			return answerHeartbeats(conn)
		},
		prices: keepSending("A"),
	}
	srv := httptest.NewServer(fake)
	var st statusLog
	var logs logBuffer
	s := NewStream(wsURL(srv), "KEY", nil, st.onStatus, slog.New(slog.NewTextHandler(&logs, nil)))
	s.replyTimeout, s.unansweredWait = 200*time.Millisecond, 50*time.Millisecond
	s.heartbeat, s.heartbeatTimeout = 20*time.Millisecond, 300*time.Millisecond
	s.Subscribe("A")
	startStream(t, srv, s)
	waitFor(t, "A taken", func() bool { return st.is("A", true) })
	s.Subscribe("B") // no reply on this connection
	waitFor(t, "a disconnect", func() bool { return strings.Contains(logs.String(), "market stream disconnected") })
	var line string
	for l := range strings.Lines(logs.String()) {
		if strings.Contains(l, "market stream disconnected") {
			line = l
			break
		}
	}
	m := regexp.MustCompile(`last_message_ago=(\S+)`).FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("log line %q has no last_message_ago", line)
	}
	if ago, err := time.ParseDuration(m[1]); err != nil || ago > 150*time.Millisecond {
		t.Fatalf("last_message_ago=%s (%v), want under 150ms: prices came every 20ms until the end", m[1], err)
	}
}
