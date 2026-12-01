// Package transport implements a Mercure transport backed by Redis Streams.
//
// Every hub instance appends updates to one shared stream with XADD and runs
// its own blocking XREAD loop, fanning entries out to its local subscribers.
// Updates published on any instance therefore reach subscribers connected to
// every instance, and the stream doubles as the history used to replay
// updates for the Last-Event-ID reconnection mechanism.
package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dunglas/mercure"
	"github.com/redis/go-redis/v9"
)

const (
	// DefaultStream is the name of the Redis stream used when none is configured.
	DefaultStream = "mercure"

	// DefaultMaxLength is the approximate number of updates kept in the stream
	// when no limit is configured.
	DefaultMaxLength int64 = 10000

	// minHistoryScan is the floor of the number of stream entries searched for a
	// requested Last-Event-ID, mirroring the Bolt transport's bound.
	minHistoryScan int64 = 10000

	// historyPageSize is the number of entries fetched per XREVRANGE call.
	historyPageSize int64 = 200

	// readBlock is how long a single XREAD call blocks waiting for entries.
	readBlock = 5 * time.Second

	// readCount is the maximum number of entries returned by a single XREAD call.
	readCount int64 = 500

	// liveTimeout is how long the read loop may fail continuously before Live reports an error.
	liveTimeout = time.Minute

	fieldID     = "id"
	fieldUpdate = "update"
)

// Options configures a RedisTransport.
type Options struct {
	// Stream is the Redis stream key shared by all hub instances.
	Stream string

	// MaxLength is the approximate number of updates kept in the stream
	// (XADD MAXLEN ~). Zero selects DefaultMaxLength, a negative value
	// disables trimming.
	MaxLength int64
}

// RedisTransport implements mercure.Transport on top of Redis Streams.
type RedisTransport struct {
	mu sync.RWMutex

	client      redis.UniversalClient
	logger      *slog.Logger
	subscribers *mercure.SubscriberList
	stream      string
	maxLength   int64

	// lastStreamID is the ID of the last stream entry fanned out to local
	// subscribers; it is the boundary between history and live updates.
	lastStreamID string
	// lastEventID is the Mercure ID of the update stored at lastStreamID.
	lastEventID string

	lastReadOK atomic.Int64 // Unix nanoseconds of the last successful read.

	cancel     context.CancelFunc
	done       chan struct{}
	closed     chan struct{}
	closedOnce sync.Once
}

// NewRedisTransport creates a transport using client. The transport takes
// ownership of client and closes it in Close.
//
// The constructor fetches the stream's last entry so that live delivery starts
// exactly after it. If Redis is unreachable it returns an error.
func NewRedisTransport(
	ctx context.Context,
	client redis.UniversalClient,
	subscriberList *mercure.SubscriberList,
	logger *slog.Logger,
	opts Options,
) (*RedisTransport, error) {
	if opts.Stream == "" {
		opts.Stream = DefaultStream
	}

	if opts.MaxLength == 0 {
		opts.MaxLength = DefaultMaxLength
	}

	if logger == nil {
		logger = slog.Default()
	}

	t := &RedisTransport{
		client:      client,
		logger:      logger,
		subscribers: subscriberList,
		stream:      opts.Stream,
		maxLength:   opts.MaxLength,
		lastEventID: mercure.EarliestLastEventID,
		done:        make(chan struct{}),
		closed:      make(chan struct{}),
	}

	if err := t.bootstrap(ctx); err != nil {
		return nil, err
	}

	t.lastReadOK.Store(time.Now().UnixNano())

	loopCtx, cancel := context.WithCancel(context.Background())
	t.cancel = cancel

	go t.readLoop(loopCtx)

	return t, nil
}

// bootstrap positions the read cursor at the stream's last entry.
func (t *RedisTransport) bootstrap(ctx context.Context) error {
	msgs, err := t.client.XRevRangeN(ctx, t.stream, "+", "-", 1).Result()
	if err != nil {
		return fmt.Errorf("opencure: reading last entry of stream %q: %w", t.stream, err)
	}

	t.lastStreamID = "0-0"

	if len(msgs) == 1 {
		t.lastStreamID = msgs[0].ID
		if id, ok := msgs[0].Values[fieldID].(string); ok {
			t.lastEventID = id
		}
	}

	return nil
}

// wireUpdate is the JSON representation of an update stored in the stream.
type wireUpdate struct {
	ID      string   `json:"id"`
	Type    string   `json:"type,omitempty"`
	Retry   uint64   `json:"retry,omitempty"`
	Data    string   `json:"data"`
	Topics  []string `json:"topics"`
	Private bool     `json:"private,omitempty"`
}

func encodeUpdate(u *mercure.Update) ([]byte, error) {
	b, err := json.Marshal(wireUpdate{
		ID:      u.ID,
		Type:    u.Type,
		Retry:   u.Retry,
		Data:    u.Data,
		Topics:  u.Topics,
		Private: u.Private,
	})
	if err != nil {
		return nil, fmt.Errorf("opencure: encoding update: %w", err)
	}

	return b, nil
}

func decodeMessage(msg redis.XMessage) (*mercure.Update, error) {
	raw, ok := msg.Values[fieldUpdate].(string)
	if !ok {
		return nil, fmt.Errorf("opencure: stream entry %s has no %q field", msg.ID, fieldUpdate)
	}

	var w wireUpdate
	if err := json.Unmarshal([]byte(raw), &w); err != nil {
		return nil, fmt.Errorf("opencure: decoding stream entry %s: %w", msg.ID, err)
	}

	return &mercure.Update{
		Event:   mercure.Event{ID: w.ID, Type: w.Type, Retry: w.Retry, Data: w.Data},
		Topics:  w.Topics,
		Private: w.Private,
	}, nil
}

func (t *RedisTransport) isClosed() bool {
	select {
	case <-t.closed:
		return true
	default:
		return false
	}
}

// Dispatch appends the update to the stream. Local subscribers, like those of
// every other hub instance, receive it from the read loop, so all instances
// deliver updates in the same order.
func (t *RedisTransport) Dispatch(ctx context.Context, update *mercure.Update) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	update.AssignUUID()

	payload, err := encodeUpdate(update)
	if err != nil {
		return err
	}

	args := &redis.XAddArgs{
		Stream: t.stream,
		Values: []any{fieldID, update.ID, fieldUpdate, payload},
	}

	if t.maxLength > 0 {
		args.MaxLen = t.maxLength
		args.Approx = true
	}

	if err := t.client.XAdd(ctx, args).Err(); err != nil {
		return fmt.Errorf("opencure: XADD to stream %q: %w", t.stream, err)
	}

	return nil
}

// AddSubscriber adds a subscriber and replays the history it asked for.
func (t *RedisTransport) AddSubscriber(ctx context.Context, s *mercure.LocalSubscriber) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	// Entries after the snapshot are delivered by the read loop and queued by
	// the subscriber until Ready; entries up to it come from history.
	t.mu.Lock()
	t.subscribers.Add(s)
	toStreamID := t.lastStreamID
	t.mu.Unlock()

	if s.RequestLastEventIDSet {
		if err := t.dispatchHistory(ctx, s, toStreamID); err != nil {
			return err
		}
	}

	s.Ready(ctx)

	return nil
}

// dispatchHistory replays the updates following s.RequestLastEventID, up to
// and including toStreamID. It always calls s.HistoryDispatched exactly once.
func (t *RedisTransport) dispatchHistory(ctx context.Context, s *mercure.LocalSubscriber, toStreamID string) error {
	if toStreamID == "0-0" {
		s.HistoryDispatched(mercure.EarliestLastEventID)

		return nil
	}

	earliest := s.RequestLastEventID == mercure.EarliestLastEventID

	updates, found, err := t.collectHistory(ctx, toStreamID, s.RequestLastEventID, earliest)
	if err != nil {
		s.HistoryDispatched(mercure.EarliestLastEventID)

		return err
	}

	if !earliest && !found {
		// Nothing replayed: "earliest" tells the subscriber to re-fetch state.
		s.HistoryDispatched(mercure.EarliestLastEventID)

		if t.logger.Enabled(ctx, slog.LevelInfo) {
			t.logger.LogAttrs(ctx, slog.LevelInfo, "Can't find requested LastEventID",
				slog.String("last_event_id", s.RequestLastEventID))
		}

		return nil
	}

	for _, u := range updates {
		if s.Match(u) && !s.Dispatch(ctx, u, true) {
			break
		}
	}

	if earliest {
		s.HistoryDispatched(mercure.EarliestLastEventID)
	} else {
		// The subscriber already knows this id; echoing it is not a disclosure.
		s.HistoryDispatched(s.RequestLastEventID)
	}

	return nil
}

// historyScanLimit bounds the number of entries searched for a Last-Event-ID.
func (t *RedisTransport) historyScanLimit() int64 {
	if t.maxLength > minHistoryScan {
		return t.maxLength
	}

	return minHistoryScan
}

// collectHistory walks the stream backwards from toStreamID. With earliest set
// it returns up to historyScanLimit entries; otherwise it returns the entries
// following the most recent occurrence of lastEventID, and whether it was found
// within the scan limit. Updates are returned in stream order.
func (t *RedisTransport) collectHistory(
	ctx context.Context,
	toStreamID, lastEventID string,
	earliest bool,
) ([]*mercure.Update, bool, error) {
	limit := t.historyScanLimit()

	var (
		reversed []*mercure.Update
		scanned  int64
		found    bool
	)

	end := toStreamID

scan:
	for scanned < limit {
		msgs, err := t.client.XRevRangeN(ctx, t.stream, end, "-", min(historyPageSize, limit-scanned)).Result()
		if err != nil {
			return nil, false, fmt.Errorf("opencure: reading history of stream %q: %w", t.stream, err)
		}

		for _, msg := range msgs {
			scanned++

			if !earliest {
				if id, _ := msg.Values[fieldID].(string); id == lastEventID {
					found = true

					break scan
				}
			}

			u, err := decodeMessage(msg)
			if err != nil {
				if t.logger.Enabled(ctx, slog.LevelError) {
					t.logger.LogAttrs(ctx, slog.LevelError, "Skipping undecodable stream entry", slog.Any("error", err))
				}

				continue
			}

			reversed = append(reversed, u)
		}

		if int64(len(msgs)) < historyPageSize {
			break
		}

		end = "(" + msgs[len(msgs)-1].ID
	}

	if !earliest && !found {
		return nil, false, nil
	}

	updates := make([]*mercure.Update, len(reversed))
	for i, u := range reversed {
		updates[len(reversed)-1-i] = u
	}

	return updates, found, nil
}

// RemoveSubscriber removes a subscriber from the transport.
func (t *RedisTransport) RemoveSubscriber(_ context.Context, s *mercure.LocalSubscriber) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	t.subscribers.Remove(s)

	return nil
}

// GetSubscribers returns the last event ID and the subscribers connected to
// this hub instance. Subscribers connected to other instances are not listed.
func (t *RedisTransport) GetSubscribers(_ context.Context) (string, []*mercure.Subscriber, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var subscribers []*mercure.Subscriber

	t.subscribers.Walk(0, func(s *mercure.LocalSubscriber) bool {
		subscribers = append(subscribers, &s.Subscriber)

		return true
	})

	return t.lastEventID, subscribers, nil
}

// readLoop tails the stream and fans entries out to local subscribers until ctx is canceled.
func (t *RedisTransport) readLoop(ctx context.Context) {
	defer close(t.done)

	backoff := 100 * time.Millisecond

	for {
		t.mu.RLock()
		cursor := t.lastStreamID
		t.mu.RUnlock()

		streams, err := t.client.XRead(ctx, &redis.XReadArgs{
			Streams: []string{t.stream, cursor},
			Count:   readCount,
			Block:   readBlock,
		}).Result()

		if ctx.Err() != nil {
			return
		}

		if err != nil && !errors.Is(err, redis.Nil) {
			if t.logger.Enabled(ctx, slog.LevelError) {
				t.logger.LogAttrs(ctx, slog.LevelError, "Unable to read from Redis stream",
					slog.String("stream", t.stream), slog.Any("error", err))
			}

			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}

			backoff = min(backoff*2, 5*time.Second)

			continue
		}

		backoff = 100 * time.Millisecond
		t.lastReadOK.Store(time.Now().UnixNano())

		for _, stream := range streams {
			t.fanOut(ctx, stream.Messages)
		}
	}
}

func (t *RedisTransport) fanOut(ctx context.Context, msgs []redis.XMessage) {
	t.mu.Lock()
	defer t.mu.Unlock()

	for _, msg := range msgs {
		t.lastStreamID = msg.ID

		u, err := decodeMessage(msg)
		if err != nil {
			if t.logger.Enabled(ctx, slog.LevelError) {
				t.logger.LogAttrs(ctx, slog.LevelError, "Skipping undecodable stream entry", slog.Any("error", err))
			}

			continue
		}

		t.lastEventID = u.ID

		for _, s := range t.subscribers.MatchAny(u) {
			s.Dispatch(ctx, u, false)
		}
	}
}

// Ready reports whether Redis answers a PING.
func (t *RedisTransport) Ready(ctx context.Context) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	if err := t.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("opencure: redis unreachable: %w", err)
	}

	return nil
}

// Live reports an error when the read loop has been failing for longer than a minute.
func (t *RedisTransport) Live(_ context.Context) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	if since := time.Since(time.Unix(0, t.lastReadOK.Load())); since > liveTimeout {
		return fmt.Errorf("opencure: no successful read from stream %q for %s", t.stream, since.Round(time.Second))
	}

	return nil
}

// Close stops the read loop, disconnects local subscribers and closes the Redis client.
func (t *RedisTransport) Close(_ context.Context) (err error) {
	t.closedOnce.Do(func() {
		close(t.closed)
		t.cancel()

		// Closing the client interrupts the blocking XREAD, which go-redis does
		// not abort on context cancellation.
		if cerr := t.client.Close(); cerr != nil {
			err = fmt.Errorf("opencure: closing redis client: %w", cerr)
		}

		<-t.done

		t.mu.Lock()
		t.subscribers.Walk(0, func(s *mercure.LocalSubscriber) bool {
			s.Disconnect()

			return true
		})
		t.mu.Unlock()
	})

	return err
}

// Interface guards.
var (
	_ mercure.Transport              = (*RedisTransport)(nil)
	_ mercure.TransportSubscribers   = (*RedisTransport)(nil)
	_ mercure.TransportHealthChecker = (*RedisTransport)(nil)
)
