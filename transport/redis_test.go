package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dunglas/mercure"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testTopic = "https://example.com/books/1"

// testClient returns a client for the test Redis deployment, configured with
// OPENCURE_REDIS_URL and OPENCURE_REDIS_MODE, or skips the test.
func testClient(t *testing.T) redis.UniversalClient {
	t.Helper()

	url := os.Getenv("OPENCURE_REDIS_URL")
	if url == "" {
		t.Skip("OPENCURE_REDIS_URL is not set")
	}

	c, err := NewClient(testMode(), url)
	require.NoError(t, err)

	return c
}

func testMode() Mode {
	return Mode(os.Getenv("OPENCURE_REDIS_MODE"))
}

// standaloneOptions returns the options of a standalone test server, or
// skips tests that need to manipulate the connection itself.
func standaloneOptions(t *testing.T) *redis.Options {
	t.Helper()

	if m := testMode(); m != "" && m != ModeStandalone {
		t.Skip("requires a standalone Redis")
	}

	opts, err := redis.ParseURL(os.Getenv("OPENCURE_REDIS_URL"))
	require.NoError(t, err)

	opts.ContextTimeoutEnabled = true

	return opts
}

// testStream returns a stream name unique to the test and deletes it afterwards.
func testStream(t *testing.T) string {
	t.Helper()

	b := make([]byte, 6)
	_, _ = rand.Read(b)
	stream := "opencure-test:" + t.Name() + ":" + hex.EncodeToString(b)

	t.Cleanup(func() {
		c := testClient(t)
		defer c.Close()

		_ = c.Del(context.Background(), stream).Err()
	})

	return stream
}

func newTransport(t *testing.T, stream string, maxLength int64) *RedisTransport {
	t.Helper()

	tr, err := NewRedisTransport(t.Context(), testClient(t), mercure.NewSubscriberList(0), slog.Default(), Options{
		Stream:    stream,
		MaxLength: maxLength,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, tr.Close(context.Background()))
	})

	return tr
}

func newSubscriber(t *testing.T, lastEventID string, topics []string, private []string) *mercure.LocalSubscriber {
	t.Helper()

	tms, err := mercure.NewTopicMatcherStore(1000)
	require.NoError(t, err)

	toMatchers := func(patterns []string) []mercure.TopicMatcher {
		m := make([]mercure.TopicMatcher, 0, len(patterns))
		for _, p := range patterns {
			m = append(m, mercure.TopicMatcher{Type: mercure.MatcherTypeExact, Pattern: p})
		}

		return m
	}

	s := mercure.NewLocalSubscriber(lastEventID, slog.Default(), tms)
	s.SetMatchers(toMatchers(topics), toMatchers(private))

	return s
}

func dispatch(t *testing.T, tr *RedisTransport, id string, private bool) {
	t.Helper()

	require.NoError(t, tr.Dispatch(t.Context(), &mercure.Update{
		Event:   mercure.Event{ID: id, Data: "data " + id},
		Topics:  []string{testTopic},
		Private: private,
	}))
}

func receive(t *testing.T, s *mercure.LocalSubscriber) *mercure.Update {
	t.Helper()

	select {
	case u, ok := <-s.Receive():
		require.True(t, ok, "subscriber was disconnected")

		return u
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for an update")

		return nil
	}
}

func assertNothingReceived(t *testing.T, s *mercure.LocalSubscriber) {
	t.Helper()

	select {
	case u := <-s.Receive():
		assert.Failf(t, "unexpected update", "got %q", u.ID)
	case <-time.After(300 * time.Millisecond):
	}
}

// waitForLastEventID blocks until tr's read loop has consumed the update id.
func waitForLastEventID(t *testing.T, tr *RedisTransport, id string) {
	t.Helper()

	require.Eventually(t, func() bool {
		last, _, _ := tr.GetSubscribers(t.Context())

		return last == id
	}, 5*time.Second, 10*time.Millisecond)
}

func TestCrossInstanceDelivery(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newTransport(t, stream, 0)
	b := newTransport(t, stream, 0)

	sa := newSubscriber(t, "", []string{testTopic}, nil)
	sb := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, a.AddSubscriber(t.Context(), sa))
	require.NoError(t, b.AddSubscriber(t.Context(), sb))

	dispatch(t, a, "1", false)

	ub := receive(t, sb)
	assert.Equal(t, "1", ub.ID)
	assert.Equal(t, "data 1", ub.Data)
	assert.Equal(t, []string{testTopic}, ub.Topics)

	assert.Equal(t, "1", receive(t, sa).ID, "the publishing instance delivers to its own subscribers")
}

func TestUpdateRoundTrip(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newTransport(t, stream, 0)
	b := newTransport(t, stream, 0)

	s := newSubscriber(t, "", []string{"https://example.com/alt"}, nil)
	require.NoError(t, b.AddSubscriber(t.Context(), s))

	want := &mercure.Update{
		Event:  mercure.Event{ID: "urn:uuid:x", Type: "message", Retry: 1500, Data: "line 1\nline 2"},
		Topics: []string{testTopic, "https://example.com/alt"},
	}
	require.NoError(t, a.Dispatch(t.Context(), want))

	got := receive(t, s)
	assert.Equal(t, want.Event, got.Event)
	assert.Equal(t, want.Topics, got.Topics)
	assert.False(t, got.Private)
}

func TestDispatchAssignsID(t *testing.T) {
	t.Parallel()

	tr := newTransport(t, testStream(t), 0)

	u := &mercure.Update{Topics: []string{testTopic}}
	require.NoError(t, tr.Dispatch(t.Context(), u))
	assert.NotEmpty(t, u.ID)

	waitForLastEventID(t, tr, u.ID)
}

func TestHistoryReplayAcrossInstances(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newTransport(t, stream, 0)

	for i := 1; i <= 10; i++ {
		dispatch(t, a, strconv.Itoa(i), false)
	}

	// b starts after the updates were published and finds them in the stream.
	b := newTransport(t, stream, 0)
	last, _, _ := b.GetSubscribers(t.Context())
	assert.Equal(t, "10", last)

	s := newSubscriber(t, "8", []string{testTopic}, nil)
	require.NoError(t, b.AddSubscriber(t.Context(), s))

	assert.Equal(t, "9", receive(t, s).ID)
	assert.Equal(t, "10", receive(t, s).ID)

	dispatch(t, a, "11", false)
	assert.Equal(t, "11", receive(t, s).ID)
	assertNothingReceived(t, s)
}

func TestHistoryEarliest(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	tr := newTransport(t, stream, 0)

	for i := 1; i <= 5; i++ {
		dispatch(t, tr, strconv.Itoa(i), false)
	}

	waitForLastEventID(t, tr, "5")

	s := newSubscriber(t, mercure.EarliestLastEventID, []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))

	for i := 1; i <= 5; i++ {
		assert.Equal(t, strconv.Itoa(i), receive(t, s).ID)
	}

	assertNothingReceived(t, s)
}

func TestHistorySpansSeveralPages(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	tr := newTransport(t, stream, 0)

	const n = int(historyPageSize)*2 + 10
	for i := 1; i <= n; i++ {
		dispatch(t, tr, strconv.Itoa(i), false)
	}

	waitForLastEventID(t, tr, strconv.Itoa(n))

	s := newSubscriber(t, "3", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))

	for i := 4; i <= n; i++ {
		require.Equal(t, strconv.Itoa(i), receive(t, s).ID)
	}
}

func TestUnknownLastEventIDReplaysNothing(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	tr := newTransport(t, stream, 0)

	dispatch(t, tr, "1", false)
	waitForLastEventID(t, tr, "1")

	s := newSubscriber(t, "does-not-exist", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))
	assertNothingReceived(t, s)

	dispatch(t, tr, "2", false)
	assert.Equal(t, "2", receive(t, s).ID)
}

func TestLastEventIDOnEmptyStream(t *testing.T) {
	t.Parallel()

	tr := newTransport(t, testStream(t), 0)

	s := newSubscriber(t, "1", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))

	dispatch(t, tr, "2", false)
	assert.Equal(t, "2", receive(t, s).ID)
}

func TestPrivateUpdates(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newTransport(t, stream, 0)
	b := newTransport(t, stream, 0)

	public := newSubscriber(t, "", []string{testTopic}, nil)
	authorized := newSubscriber(t, "", []string{testTopic}, []string{testTopic})
	require.NoError(t, b.AddSubscriber(t.Context(), public))
	require.NoError(t, b.AddSubscriber(t.Context(), authorized))

	dispatch(t, a, "secret", true)
	dispatch(t, a, "open", false)

	assert.Equal(t, "secret", receive(t, authorized).ID)
	assert.Equal(t, "open", receive(t, authorized).ID)
	assert.Equal(t, "open", receive(t, public).ID, "private updates must not reach unauthorized subscribers")

	// Nor through history.
	replay := newSubscriber(t, mercure.EarliestLastEventID, []string{testTopic}, nil)
	require.NoError(t, b.AddSubscriber(t.Context(), replay))
	assert.Equal(t, "open", receive(t, replay).ID)
	assertNothingReceived(t, replay)
}

// TestNoGapOrDuplicateWhileReconnecting subscribes with a Last-Event-ID while
// another instance keeps publishing, and checks the subscriber sees every
// update after that ID exactly once, in order.
func TestNoGapOrDuplicateWhileReconnecting(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newTransport(t, stream, 0)
	b := newTransport(t, stream, 0)

	dispatch(t, a, "0", false)

	const total = 300

	var wg sync.WaitGroup

	wg.Go(func() {
		for i := 1; i <= total; i++ {
			dispatch(t, a, strconv.Itoa(i), false)
		}
	})

	time.Sleep(20 * time.Millisecond)

	s := newSubscriber(t, "0", []string{testTopic}, nil)
	require.NoError(t, b.AddSubscriber(t.Context(), s))

	for i := 1; i <= total; i++ {
		require.Equal(t, strconv.Itoa(i), receive(t, s).ID)
	}

	wg.Wait()
	assertNothingReceived(t, s)
}

func TestMaxLengthTrimsStream(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	tr := newTransport(t, stream, 100)

	for i := 1; i <= 1000; i++ {
		dispatch(t, tr, strconv.Itoa(i), false)
	}

	n, err := tr.client.XLen(t.Context(), stream).Result()
	require.NoError(t, err)
	assert.Less(t, n, int64(1000))
	assert.GreaterOrEqual(t, n, int64(100))
}

func TestGetSubscribersListsLocalSubscribers(t *testing.T) {
	t.Parallel()

	tr := newTransport(t, testStream(t), 0)

	last, subscribers, err := tr.GetSubscribers(t.Context())
	require.NoError(t, err)
	assert.Equal(t, mercure.EarliestLastEventID, last)
	assert.Empty(t, subscribers)

	s := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))

	_, subscribers, err = tr.GetSubscribers(t.Context())
	require.NoError(t, err)
	require.Len(t, subscribers, 1)
	assert.Equal(t, s.ID, subscribers[0].ID)

	require.NoError(t, tr.RemoveSubscriber(t.Context(), s))

	_, subscribers, err = tr.GetSubscribers(t.Context())
	require.NoError(t, err)
	assert.Empty(t, subscribers)
}

func TestHealth(t *testing.T) {
	t.Parallel()

	tr := newTransport(t, testStream(t), 0)

	require.NoError(t, tr.Ready(t.Context()))
	require.NoError(t, tr.Live(t.Context()))

	tr.lastLoop.Store(time.Now().Add(-2 * liveTimeout).UnixNano())
	require.Error(t, tr.Live(t.Context()))
}

func TestClose(t *testing.T) {
	t.Parallel()

	tr, err := NewRedisTransport(t.Context(), testClient(t), mercure.NewSubscriberList(0), slog.Default(), Options{
		Stream: testStream(t),
	})
	require.NoError(t, err)

	s := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))

	start := time.Now()
	require.NoError(t, tr.Close(t.Context()))
	assert.Less(t, time.Since(start), readBlock, "Close must interrupt the blocking read")
	require.NoError(t, tr.Close(t.Context()), "Close is idempotent")

	_, ok := <-s.Receive()
	assert.False(t, ok, "subscribers are disconnected")

	assert.True(t, errors.Is(tr.Dispatch(t.Context(), &mercure.Update{Topics: []string{testTopic}}), mercure.ErrClosedTransport))
	assert.True(t, errors.Is(tr.AddSubscriber(t.Context(), s), mercure.ErrClosedTransport))
	assert.True(t, errors.Is(tr.RemoveSubscriber(t.Context(), s), mercure.ErrClosedTransport))
	assert.True(t, errors.Is(tr.Ready(t.Context()), mercure.ErrClosedTransport))
}

func TestUnreachableRedisDoesNotFailStartup(t *testing.T) {
	t.Parallel()

	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1, ContextTimeoutEnabled: true})

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	tr, err := NewRedisTransport(ctx, client, mercure.NewSubscriberList(0), slog.Default(), Options{Stream: "opencure-test:unreachable"})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, tr.Close(context.Background())) })

	require.Error(t, tr.Ready(t.Context()))
	require.NoError(t, tr.Live(t.Context()), "a Redis outage must not fail the liveness check")
	require.Error(t, tr.Dispatch(t.Context(), &mercure.Update{Topics: []string{testTopic}}))

	s := newSubscriber(t, "some-id", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s), "subscribing works without Redis, with no history")
}

// proxyLater reserves a local address and returns it with a function that
// starts forwarding it to target.
func proxyLater(t *testing.T, target string) (string, func()) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	return addr, func() {
		ln, err := net.Listen("tcp", addr)
		require.NoError(t, err)

		t.Cleanup(func() { _ = ln.Close() })

		go func() {
			for {
				in, err := ln.Accept()
				if err != nil {
					return
				}

				out, err := net.Dial("tcp", target)
				if err != nil {
					_ = in.Close()

					continue
				}

				go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
				go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
			}
		}()
	}
}

func TestConnectsWhenRedisComesUpLater(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	opts := standaloneOptions(t)
	addr, start := proxyLater(t, opts.Addr)

	lateOpts := *opts
	lateOpts.Addr = addr
	lateOpts.DialTimeout = 100 * time.Millisecond
	lateOpts.MaxRetries = -1

	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	late, err := NewRedisTransport(ctx, redis.NewClient(&lateOpts), mercure.NewSubscriberList(0), slog.Default(), Options{Stream: stream})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, late.Close(context.Background())) })
	require.Error(t, late.Ready(t.Context()))

	start()

	require.Eventually(t, func() bool { return late.Ready(t.Context()) == nil }, 15*time.Second, 50*time.Millisecond)

	s := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, late.AddSubscriber(t.Context(), s))

	dispatch(t, newTransport(t, stream, 0), "1", false)
	assert.Equal(t, "1", receive(t, s).ID)
}

func TestInvalidEntriesAreSkipped(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	tr := newTransport(t, stream, 0)

	s := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))

	// Entries written straight to Redis, bypassing Dispatch.
	for _, raw := range []string{
		`{"id":"x\nevent: injected","data":"d","topics":["` + testTopic + `"]}`,
		`{"id":"x","type":"t\r\ndata: injected","data":"d","topics":["` + testTopic + `"]}`,
		`{"id":"x","data":"d","topics":[]}`,
		`{"id":"","data":"d","topics":["` + testTopic + `"]}`,
		`not json`,
	} {
		require.NoError(t, tr.client.XAdd(t.Context(), &redis.XAddArgs{Stream: stream, Values: []any{fieldID, "x", fieldUpdate, raw}}).Err())
	}

	require.NoError(t, tr.client.XAdd(t.Context(), &redis.XAddArgs{Stream: stream, Values: []any{"other", "field"}}).Err())

	dispatch(t, tr, "valid", false)
	assert.Equal(t, "valid", receive(t, s).ID)
	assertNothingReceived(t, s)

	replay := newSubscriber(t, mercure.EarliestLastEventID, []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), replay))
	assert.Equal(t, "valid", receive(t, replay).ID)
	assertNothingReceived(t, replay)
}

func TestHistoryWindowOnUntrimmedStream(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	tr := newTransport(t, stream, -1)
	tr.minScan = 5

	for i := 1; i <= 20; i++ {
		dispatch(t, tr, strconv.Itoa(i), false)
	}

	waitForLastEventID(t, tr, "20")

	t.Run("earliest replays the most recent window", func(t *testing.T) {
		s := newSubscriber(t, mercure.EarliestLastEventID, []string{testTopic}, nil)
		require.NoError(t, tr.AddSubscriber(t.Context(), s))

		for i := 16; i <= 20; i++ {
			assert.Equal(t, strconv.Itoa(i), receive(t, s).ID)
		}

		assertNothingReceived(t, s)
	})

	t.Run("an id inside the window is found", func(t *testing.T) {
		s := newSubscriber(t, "16", []string{testTopic}, nil)
		require.NoError(t, tr.AddSubscriber(t.Context(), s))

		for i := 17; i <= 20; i++ {
			assert.Equal(t, strconv.Itoa(i), receive(t, s).ID)
		}

		assertNothingReceived(t, s)
	})

	t.Run("an id outside the window is not", func(t *testing.T) {
		s := newSubscriber(t, "3", []string{testTopic}, nil)
		require.NoError(t, tr.AddSubscriber(t.Context(), s))
		assertNothingReceived(t, s)
	})
}

func TestReusedIDResolvesToMostRecent(t *testing.T) {
	t.Parallel()

	tr := newTransport(t, testStream(t), 0)

	for _, id := range []string{"a", "dup", "b", "dup", "c"} {
		dispatch(t, tr, id, false)
	}

	waitForLastEventID(t, tr, "c")

	s := newSubscriber(t, "dup", []string{testTopic}, nil)
	require.NoError(t, tr.AddSubscriber(t.Context(), s))
	assert.Equal(t, "c", receive(t, s).ID)
	assertNothingReceived(t, s)
}
