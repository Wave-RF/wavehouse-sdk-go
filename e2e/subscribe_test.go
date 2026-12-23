package e2e

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wavehouse "github.com/Wave-RF/wavehouse-sdk-go"
)

// ingest posts rows to e2e_events in one request, through the server directly
// so a broken SDK insert can't fail the stream tests.
func ingest(t *testing.T, rows ...map[string]any) {
	t.Helper()
	require.NoError(t, adminCall(t.Context(), http.MethodPost, "/v1/ingest?table=e2e_events", rows))
}

// pump reads sub on its own goroutine until it ends.
func pump(sub *wavehouse.Subscription) <-chan wavehouse.Event {
	ch := make(chan wavehouse.Event, 1024)
	go func() {
		defer close(ch)
		for sub.Next() {
			ch <- sub.Event()
		}
	}()
	return ch
}

// collect returns the next n events whose name column is name, skipping
// other tests' rows, and fails if they don't arrive within 20s.
func collect(t *testing.T, events <-chan wavehouse.Event, name string, n int) []wavehouse.Event {
	t.Helper()
	var got []wavehouse.Event
	timeout := time.After(20 * time.Second)
	for len(got) < n {
		select {
		case ev, ok := <-events:
			require.True(t, ok, "the stream ended")
			if ev.Row()["name"] == name {
				got = append(got, ev)
			}
		case <-timeout:
			require.FailNowf(t, "timed out", "%d of %d %q events arrived", len(got), n, name)
		}
	}
	return got
}

// subscribe opens a subscription closed with the test.
func subscribe(t *testing.T, c *wavehouse.Client, opts *wavehouse.SubscribeOptions) *wavehouse.Subscription {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	sub, err := c.Subscribe(ctx, "e2e_events", opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Close() })
	return sub
}

// warmUp inserts rows until one arrives on events. The server answers before it registers the stream
// (WaveHouse#784), so a row sent at once can be missed; one that arrives proves the stream is registered.
func warmUp(t *testing.T, events <-chan wavehouse.Event) {
	t.Helper()
	warm := uniqueName(t) + "-warm"
	for tries := 1; ; tries++ {
		require.LessOrEqual(t, tries, 40, "no warm-up row arrived")
		ingest(t, eventRow(warm, 0))
		wait := time.After(250 * time.Millisecond)
		for waiting := true; waiting; {
			select {
			case ev := <-events:
				if ev.Row()["name"] == warm {
					t.Logf("first warm-up row arrived after %d inserts", tries)
					return
				}
			case <-wait:
				waiting = false
			}
		}
	}
}

func TestSubscribeLive(t *testing.T) {
	live := make(chan struct{}, 1)
	sub := subscribe(t, newClient(t), &wavehouse.SubscribeOptions{OnState: func(s wavehouse.State) {
		if s == wavehouse.StateLive {
			select {
			case live <- struct{}{}:
			default:
			}
		}
	}})
	select {
	case <-live:
	default:
		require.FailNow(t, "Subscribe returned before reporting StateLive")
	}
	events := pump(sub)
	warmUp(t, events)

	name := uniqueName(t)
	a, b := eventRow(name, 1.5), eventRow(name, 0)
	b["value"] = json.Number("9007199254740993") // above 2^53: a float64 would round it
	sent := time.Now()
	ingest(t, a, b)

	got := collect(t, events, name, 2)
	cols := []string{"event_id", "name", "value", "ts"}
	for i, want := range []map[string]any{a, b} {
		ev := got[i]
		assert.Equal(t, "e2e_events", ev.Table)
		assert.Equal(t, cols, ev.Columns)
		assert.Equal(t, want["event_id"], ev.Values[0])
		assert.Equal(t, name, ev.Values[1])
		if stack.clickhouseRows {
			// The row is the stored one: the omitted ts holds its DEFAULT, now64(3).
			ts, err := ev.Row().Time("ts")
			require.NoError(t, err, "ts %#v", ev.Values[3])
			assert.WithinDuration(t, sent, ts, 10*time.Second)
		} else {
			assert.Nil(t, ev.Values[3], "the record omitted ts, so its slot is null")
		}
		assert.Equal(t, ev.ID, ev.ReceivedAt.Format(time.RFC3339Nano))
		assert.WithinDuration(t, sent, ev.ReceivedAt, 10*time.Second)
	}
	assert.Equal(t, json.Number("1.5"), got[0].Values[2])
	if stack.clickhouseRows {
		// The value as the Float64 column stores it: 2^53+1 rounds to 2^53.
		assert.Equal(t, json.Number("9007199254740992"), got[1].Values[2])
	} else {
		// The number as the producer wrote it, not as the Float64 column stores it.
		assert.Equal(t, json.Number("9007199254740993"), got[1].Values[2])
	}
	assert.Equal(t, got[0].ID, got[1].ID, "rows of one ingest request share a received_timestamp")

	var row struct {
		EventID string  `json:"event_id"`
		Name    string  `json:"name"`
		Value   float64 `json:"value"`
		TS      *string `json:"ts"`
	}
	require.NoError(t, got[0].Decode(&row))
	assert.Equal(t, a["event_id"], row.EventID)
	assert.InDelta(t, 1.5, row.Value, 0)
	if stack.clickhouseRows {
		require.NotNil(t, row.TS)
		assert.Equal(t, got[0].Values[3], *row.TS)
	} else {
		assert.Nil(t, row.TS)
	}
}

func TestSubscribeSince(t *testing.T) {
	name := uniqueName(t)
	start := time.Now().Add(-time.Second)
	ingest(t, eventRow(name, 1))
	ingest(t, eventRow(name, 2))
	// A row still waiting on the server's dedupe stage is never replayed: it arrives live, with an id.
	// Once the rows are in ClickHouse they are only in the replay.
	waitRows(t, newClient(t), name, 2)

	sub := subscribe(t, newClient(t), &wavehouse.SubscribeOptions{Since: start})
	got := collect(t, pump(sub), name, 2)
	assert.Equal(t, json.Number("1"), got[0].Values[2])
	assert.Equal(t, json.Number("2"), got[1].Values[2])
	for _, ev := range got {
		// A replay is not in timestamp order, so the server sends its rows without an id, and the
		// stream had no resume point yet.
		assert.Empty(t, ev.ID, "a replayed row's ID is the resume point in force")
	}
}

// A checkpoint is a live row's ID. The server replays from it inclusively, so the rows before it
// don't come back, and the checkpoint's own may.
func TestSubscribeResume(t *testing.T) {
	c := newClient(t)
	name := uniqueName(t)
	start := time.Now().Add(-time.Second)

	first := subscribe(t, c, nil)
	events := pump(first)
	warmUp(t, events)
	ingest(t, eventRow(name, 1))
	// The server replays by when its ingest queue took a row. The table has dedupe on, so without this
	// wait row 1 can still be on the dedupe stage when row 2 is received, and be replayed with it.
	collect(t, events, name, 1)
	ingest(t, eventRow(name, 2))
	checkpoint := collect(t, events, name, 1)[0].ID
	require.NotEmpty(t, checkpoint, "a live row carries its own id")
	require.NoError(t, first.Close())

	ingest(t, eventRow(name, 3))
	// Since would replay row 1: ResumeID has to win.
	resumed := subscribe(t, c, &wavehouse.SubscribeOptions{ResumeID: checkpoint, Since: start})
	events = pump(resumed)
	var values []json.Number
	for v := json.Number(""); v != "3"; {
		v = collect(t, events, name, 1)[0].Values[2].(json.Number)
		values = append(values, v)
	}
	// Row 1 is before the checkpoint and must not come back. Row 2 is the checkpoint itself, so it
	// may come back (at-least-once), and the log says whether it did.
	assert.NotContains(t, values, json.Number("1"))
	t.Logf("resumed from row 2's id, the stream delivered values %v", values)
}

// cutFirst lets a test cut the first stream's connection, as a proxy dropping it would, and records
// the Last-Event-ID each connection sent.
type cutFirst struct {
	base http.RoundTripper
	cut  chan struct{}
	mu   sync.Mutex
	ids  []string
}

func (c *cutFirst) RoundTrip(r *http.Request) (*http.Response, error) {
	c.mu.Lock()
	c.ids = append(c.ids, r.Header.Get("Last-Event-ID"))
	first := len(c.ids) == 1
	c.mu.Unlock()
	res, err := c.base.RoundTrip(r)
	if err == nil && first {
		body := res.Body
		go func() {
			<-c.cut
			_ = body.Close() // fails the read the subscription is blocked in
		}()
	}
	return res, err
}

func (c *cutFirst) lastEventIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.ids...)
}

// After a replay it sent whole, the server sends a resume point of its own, an id with no data. A
// reconnect resumes from it, so it is not sent the replay again.
func TestSubscribeResumesFromTheServersPoint(t *testing.T) {
	name := uniqueName(t)
	start := time.Now().Add(-time.Second)
	ingest(t, eventRow(name, 1))
	ingest(t, eventRow(name, 2))
	// Rows still on the live feed as the stream opens would also arrive live, each moving the resume
	// point to its own id. Once they are in ClickHouse they are only in the replay.
	waitRows(t, newClient(t), name, 2)

	tr := &cutFirst{base: http.DefaultTransport, cut: make(chan struct{})}
	t.Cleanup(func() {
		select {
		case <-tr.cut:
		default:
			close(tr.cut)
		}
	})
	c := newClient(t,
		wavehouse.WithHTTPClient(&http.Client{Transport: tr}),
		wavehouse.WithRetry(wavehouse.RetryPolicy{MaxAttempts: 2, MinBackoff: 2 * time.Second, MaxBackoff: 4 * time.Second}))
	reconnecting := make(chan struct{}, 1)
	events := pump(subscribe(t, c, &wavehouse.SubscribeOptions{Since: start, OnState: func(s wavehouse.State) {
		if s == wavehouse.StateReconnecting {
			select {
			case reconnecting <- struct{}{}:
			default:
			}
		}
	}}))
	replayed := collect(t, events, name, 2)
	time.Sleep(time.Second) // the point follows the replay at once; give the SDK time to read it
	close(tr.cut)
	select {
	case <-reconnecting:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the cut connection never dropped")
	}
	// The first replay can send a row twice, when the row was being recorded as written as the replay
	// ran. Those copies came before the reconnect, so they say nothing about where it resumed.
	for drained := false; !drained; {
		select {
		case ev, ok := <-events:
			require.True(t, ok, "the stream ended")
			replayed = append(replayed, ev)
		default:
			drained = true
		}
	}
	ingest(t, eventRow(name, 3)) // inside the 1.6s-2.4s backoff, after the point: the reconnect replays it

	var values []json.Number
	for v := json.Number(""); v != "3"; {
		v = collect(t, events, name, 1)[0].Values[2].(json.Number)
		values = append(values, v)
	}
	assert.Equal(t, []json.Number{"3"}, values, "the replay was sent again")
	ids := tr.lastEventIDs()
	require.GreaterOrEqual(t, len(ids), 2)
	assert.Empty(t, ids[0])
	point, err := time.Parse(time.RFC3339Nano, ids[1])
	require.NoError(t, err, "the reconnect's Last-Event-ID")
	for _, ev := range replayed {
		assert.True(t, point.After(ev.ReceivedAt), "the point %v is not after the replayed row of %v", point, ev.ReceivedAt)
	}
}

func TestSubscribeCloseEndsNext(t *testing.T) {
	sub := subscribe(t, newClient(t), nil)
	done := make(chan bool)
	go func() { done <- sub.Next() }()
	time.Sleep(100 * time.Millisecond) // let Next block on the quiet stream
	start := time.Now()
	require.NoError(t, sub.Close())
	select {
	case more := <-done:
		assert.False(t, more)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Next still blocked after Close")
	}
	assert.Less(t, time.Since(start), time.Second)
	require.NoError(t, sub.Err())
}

// dropFirst ends the first stream's body at once, as a proxy dropping the
// connection would.
type dropFirst struct {
	base http.RoundTripper
	n    atomic.Int32
}

func (d *dropFirst) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := d.base.RoundTrip(r)
	if err == nil && d.n.Add(1) == 1 {
		res.Body = endedBody{res.Body}
	}
	return res, err
}

type endedBody struct{ io.ReadCloser }

func (endedBody) Read([]byte) (int, error) { return 0, io.EOF }

// A row ingested while the stream reconnects, before it delivered anything,
// still arrives: the reconnect replays from the first connection's start.
func TestSubscribeReconnectBeforeAnyEvent(t *testing.T) {
	reconnecting := make(chan struct{}, 1)
	c := newClient(t,
		wavehouse.WithHTTPClient(&http.Client{Transport: &dropFirst{base: http.DefaultTransport}}),
		wavehouse.WithRetry(wavehouse.RetryPolicy{MaxAttempts: 2, MinBackoff: 2 * time.Second, MaxBackoff: 4 * time.Second}))
	sub := subscribe(t, c, &wavehouse.SubscribeOptions{OnState: func(s wavehouse.State) {
		if s == wavehouse.StateReconnecting {
			select {
			case reconnecting <- struct{}{}:
			default:
			}
		}
	}})
	events := pump(sub)
	select {
	case <-reconnecting:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the first connection never dropped")
	}
	name := uniqueName(t)
	ingest(t, eventRow(name, 7)) // inside the 1.6s-2.4s backoff
	got := collect(t, events, name, 1)
	assert.Equal(t, json.Number("7"), got[0].Values[2])
}

func TestSubscribeEvents(t *testing.T) {
	sub := subscribe(t, newClient(t), nil)
	events := sub.Events()
	warmUp(t, events)
	name := uniqueName(t)
	ingest(t, eventRow(name, 3))
	got := collect(t, events, name, 1)
	v, err := got[0].Row().Float64("value")
	require.NoError(t, err)
	assert.InDelta(t, 3, v, 0)

	require.NoError(t, sub.Close())
	require.Eventually(t, func() bool {
		select {
		case _, ok := <-events:
			return !ok
		default:
			return false
		}
	}, 5*time.Second, 10*time.Millisecond, "Events was not closed by Close")
	require.NoError(t, sub.Err())
}

// A table the server doesn't have is no error: the stream is accepted and stays quiet.
func TestSubscribeUnknownTable(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	sub, err := newClient(t).Subscribe(ctx, "no_such_table", nil)
	require.NoError(t, err)
	select {
	case ev := <-sub.Events():
		require.FailNowf(t, "unexpected event", "%v", ev)
	case <-time.After(time.Second):
	}
	require.NoError(t, sub.Close())
	require.NoError(t, sub.Err())
}

// statuses records the status of each stream connect.
type statuses struct {
	base http.RoundTripper
	mu   sync.Mutex
	got  []int
}

func (s *statuses) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := s.base.RoundTrip(r)
	if err == nil && r.URL.Path == "/v1/stream" {
		s.mu.Lock()
		s.got = append(s.got, res.StatusCode)
		s.mu.Unlock()
	}
	return res, err
}

func (s *statuses) list() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.got...)
}

// The server ends a stream when its token expires, and refuses a reconnect that sends the same token
// with 401. A token source that hands back its expired token once more is asked again after a backoff,
// and the stream resumes.
func TestSubscribeOutlivesItsToken(t *testing.T) {
	if !stack.managed {
		t.Skip("mints tokens with the managed server's secret")
	}
	short := mintToken("admin", 3*time.Second)
	var calls atomic.Int32
	source := func(context.Context) (string, error) {
		// The first connect and the first reconnect, after the server ended the stream, get the short token.
		if calls.Add(1) <= 2 {
			return short, nil
		}
		return stack.adminToken, nil
	}
	tr := &statuses{base: http.DefaultTransport}
	c, err := wavehouse.New(stack.url, wavehouse.WithTokenSource(source), wavehouse.WithHTTPClient(&http.Client{Transport: tr}))
	require.NoError(t, err)
	events := pump(subscribe(t, c, nil))
	warmUp(t, events)

	require.Eventually(t, func() bool { return len(tr.list()) >= 3 }, 20*time.Second, 100*time.Millisecond,
		"the stream did not reconnect after its token expired")
	assert.Equal(t, []int{200, 401, 200}, tr.list())
	name := uniqueName(t)
	ingest(t, eventRow(name, 1))
	got := collect(t, events, name, 1)
	assert.Equal(t, json.Number("1"), got[0].Values[2])
}
