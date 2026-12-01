package transport

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/dunglas/mercure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testHeartbeat = 100 * time.Millisecond

func newPresenceTransport(t *testing.T, stream string) *RedisTransport {
	t.Helper()

	tr, err := NewRedisTransport(t.Context(), testClient(t), mercure.NewSubscriberList(0), slog.Default(), Options{
		Stream:            stream,
		Presence:          true,
		HeartbeatInterval: testHeartbeat,
	})
	require.NoError(t, err)

	tms, err := mercure.NewTopicMatcherStore(100)
	require.NoError(t, err)
	tr.SetTopicMatcherStore(tms)

	t.Cleanup(func() {
		require.NoError(t, tr.Close(context.Background()))
	})

	t.Cleanup(func() {
		_ = testClient(t).Del(context.Background(), stream+":subscribers").Err()
	})

	return tr
}

func subscriberIDs(t *testing.T, tr *RedisTransport) []string {
	t.Helper()

	_, subscribers, err := tr.GetSubscribers(t.Context())
	require.NoError(t, err)

	ids := make([]string, 0, len(subscribers))
	for _, s := range subscribers {
		ids = append(ids, s.ID)
	}

	slices.Sort(ids)

	return ids
}

func findSubscriber(t *testing.T, tr *RedisTransport, id string) *mercure.Subscriber {
	t.Helper()

	_, subscribers, err := tr.GetSubscribers(t.Context())
	require.NoError(t, err)

	for _, s := range subscribers {
		if s.ID == id {
			return s
		}
	}

	return nil
}

func TestPresenceListsSubscribersOfEveryInstance(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newPresenceTransport(t, stream)
	b := newPresenceTransport(t, stream)

	sa := newSubscriber(t, "", []string{testTopic}, []string{testTopic})
	sa.SubscriptionPayloads = []any{map[string]any{"user": "alice"}}
	sb := newSubscriber(t, "", []string{"https://example.com/other"}, nil)

	require.NoError(t, a.AddSubscriber(t.Context(), sa))
	require.NoError(t, b.AddSubscriber(t.Context(), sb))

	want := []string{sa.ID, sb.ID}
	slices.Sort(want)

	require.Eventually(t, func() bool {
		return slices.Equal(subscriberIDs(t, a), want) && slices.Equal(subscriberIDs(t, b), want)
	}, 5*time.Second, 20*time.Millisecond)

	remote := findSubscriber(t, b, sa.ID)
	require.NotNil(t, remote)
	assert.Equal(t, sa.EscapedID, remote.EscapedID)
	assert.Equal(t, sa.SubscribedMatchers, remote.SubscribedMatchers)
	assert.Equal(t, sa.AllowedPrivateMatchers, remote.AllowedPrivateMatchers)
	assert.Equal(t, sa.EscapedMatchers, remote.EscapedMatchers)
	assert.Equal(t, []any{map[string]any{"user": "alice"}}, remote.SubscriptionPayloads)

	require.NoError(t, a.RemoveSubscriber(t.Context(), sa))

	require.Eventually(t, func() bool {
		return slices.Equal(subscriberIDs(t, b), []string{sb.ID})
	}, 5*time.Second, 20*time.Millisecond)
}

func TestPresenceRemovesClosedInstances(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	b := newPresenceTransport(t, stream)

	a, err := NewRedisTransport(t.Context(), testClient(t), mercure.NewSubscriberList(0), slog.Default(), Options{
		Stream: stream, Presence: true, HeartbeatInterval: testHeartbeat,
	})
	require.NoError(t, err)

	s := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, a.AddSubscriber(t.Context(), s))

	require.Eventually(t, func() bool { return slices.Contains(subscriberIDs(t, b), s.ID) }, 5*time.Second, 20*time.Millisecond)

	require.NoError(t, a.Close(t.Context()))
	assert.NotContains(t, subscriberIDs(t, b), s.ID, "Close removes the instance's entries")
}

func TestPresenceIgnoresAndCleansUpExpiredInstances(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	tr := newPresenceTransport(t, stream)
	key := stream + ":subscribers"

	// Entries left by an instance that crashed a while ago.
	past := time.Now().Add(-time.Minute).UnixMilli()
	require.NoError(t, tr.client.HSet(t.Context(), key,
		instancePrefix+"dead", past,
		subscriberPrefix+"dead:urn:uuid:ghost", `{"id":"urn:uuid:ghost","escaped_id":"x","subscribed":[],"escaped":[]}`,
		subscriberPrefix+"unknown:urn:uuid:orphan", `{"id":"urn:uuid:orphan","escaped_id":"y","subscribed":[],"escaped":[]}`,
	).Err())

	assert.Empty(t, subscriberIDs(t, tr))

	fields, err := tr.client.HKeys(t.Context(), key).Result()
	require.NoError(t, err)

	for _, f := range fields {
		assert.NotContains(t, f, "dead")
		assert.NotContains(t, f, "unknown")
	}
}

func TestPresenceResynchronizes(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newPresenceTransport(t, stream)
	b := newPresenceTransport(t, stream)

	s := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, a.AddSubscriber(t.Context(), s))

	require.Eventually(t, func() bool { return slices.Contains(subscriberIDs(t, b), s.ID) }, 5*time.Second, 20*time.Millisecond)

	// Simulate lost writes, as after a Redis restart without persistence.
	require.NoError(t, a.client.Del(t.Context(), stream+":subscribers").Err())
	a.presence.dirty.Store(true)

	require.Eventually(t, func() bool { return slices.Contains(subscriberIDs(t, b), s.ID) }, 5*time.Second, 20*time.Millisecond)
}

func TestWithoutPresenceOnlyLocalSubscribersAreListed(t *testing.T) {
	t.Parallel()

	stream := testStream(t)
	a := newTransport(t, stream, 0)
	b := newTransport(t, stream, 0)

	s := newSubscriber(t, "", []string{testTopic}, nil)
	require.NoError(t, a.AddSubscriber(t.Context(), s))

	time.Sleep(200 * time.Millisecond)
	assert.Empty(t, subscriberIDs(t, b))
	assert.Equal(t, []string{s.ID}, subscriberIDs(t, a))
}
