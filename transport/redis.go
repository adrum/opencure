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
	"unicode"
	"unicode/utf8"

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

	// historyPageSize is the number of entries fetched per XRANGE call, and
	// examined per XREVRANGE call by the history lookup script.
	historyPageSize int64 = 200

	// readBlock is how long a single XREAD call blocks waiting for entries.
	readBlock = 5 * time.Second

	// readCount is the maximum number of entries returned by a single XREAD call.
	readCount int64 = 500

	// maxBackoff caps the delay between attempts while Redis is unreachable.
	maxBackoff = 5 * time.Second

	// liveTimeout is how long the read loop may go without completing an
	// iteration before Live reports an error.
	liveTimeout = time.Minute

	// emptyStreamID is the cursor of a stream with no entries.
	emptyStreamID = "0-0"

	fieldID     = "id"
	fieldUpdate = "update"
)

// historyStartScript finds where a history replay starts, without sending
// entries over the network. It walks the stream backwards from ARGV[1] over at
// most ARGV[3] entries, ARGV[4] per XREVRANGE call.
//
// With a target id in ARGV[2], it returns "(" followed by the stream ID of the
// most recent entry carrying that id, the exclusive start of the replay, or
// nil when the id is not within the window. With an empty target (a request
// for the earliest history), it returns the inclusive start of the window:
// "-" when the whole stream fits in it.
var historyStartScript = redis.NewScript(`
local key, to_id, target = KEYS[1], ARGV[1], ARGV[2]
local limit, page = tonumber(ARGV[3]), tonumber(ARGV[4])

if target == '' and redis.call('XLEN', key) <= limit then
	return '-'
end

local end_id, scanned, oldest = to_id, 0, nil
while scanned < limit do
	local n = math.min(page, limit - scanned)
	local entries = redis.call('XREVRANGE', key, end_id, '-', 'COUNT', n)
	for _, e in ipairs(entries) do
		scanned = scanned + 1
		oldest = e[1]
		if target ~= '' then
			local f = e[2]
			for i = 1, #f, 2 do
				if f[i] == 'id' then
					if f[i + 1] == target then
						return '(' .. e[1]
					end
					break
				end
			end
		end
	end
	if #entries < n then
		break
	end
	end_id = '(' .. entries[#entries][1]
end

if target == '' then
	if scanned < limit or oldest == nil then
		return '-'
	end
	return oldest
end

return false
`)

// Options configures a RedisTransport.
type Options struct {
	// Stream is the Redis stream key shared by all hub instances.
	Stream string

	// MaxLength is the approximate number of updates kept in the stream
	// (XADD MAXLEN ~). Zero selects DefaultMaxLength, a negative value
	// disables trimming.
	MaxLength int64

	// Presence publishes this instance's subscribers to Redis so that
	// GetSubscribers, and so the subscription API, lists the subscribers of
	// every instance. Enable it when the hub's subscriptions API is on.
	Presence bool

	// HeartbeatInterval is how often an instance refreshes its presence.
	// An instance is considered gone after three missed heartbeats. Zero
	// selects DefaultHeartbeatInterval.
	HeartbeatInterval time.Duration
}

// RedisTransport implements mercure.Transport on top of Redis Streams.
type RedisTransport struct {
	mu sync.RWMutex

	client      redis.UniversalClient
	logger      *slog.Logger
	subscribers *mercure.SubscriberList
	stream      string
	maxLength   int64
	minScan     int64

	presence          *presence // nil unless Options.Presence is set
	topicMatcherStore *mercure.TopicMatcherStore

	// lastStreamID is the ID of the last stream entry fanned out to local
	// subscribers; it is the boundary between history and live updates.
	lastStreamID string
	// lastEventID is the Mercure ID of the update stored at lastStreamID.
	lastEventID string

	// bootstrapped is set once the read cursor has been positioned at the
	// stream's last entry; until then nothing is read or replayed.
	bootstrapped atomic.Bool
	// lastLoop is the time, in Unix nanoseconds, the read loop last ran.
	lastLoop atomic.Int64

	cancel     context.CancelFunc
	done       chan struct{}
	closed     chan struct{}
	closedOnce sync.Once
}

// NewRedisTransport creates a transport using client. The transport takes
// ownership of client and closes it in Close.
//
// The constructor tries once, bounded by ctx, to position its read cursor at
// the stream's last entry. If Redis is unreachable it still returns the
// transport, logs a warning and keeps retrying in the background: Ready
// reports an error until it succeeds, and Dispatch fails while Redis is down.
// The returned error is reserved for future validation and is currently
// always nil.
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
		minScan:     minHistoryScan,
		lastEventID: mercure.EarliestLastEventID,
		done:        make(chan struct{}),
		closed:      make(chan struct{}),
	}

	if err := t.bootstrap(ctx); err != nil && logger.Enabled(ctx, slog.LevelWarn) {
		logger.LogAttrs(ctx, slog.LevelWarn, "Redis unreachable, the transport will retry in the background",
			slog.String("stream", t.stream), slog.Any("error", err))
	}

	t.lastLoop.Store(time.Now().UnixNano())

	if opts.Presence {
		t.presence = newPresence(client, logger, t.stream, opts.HeartbeatInterval, t.localSubscribers)
	}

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

	t.mu.Lock()
	defer t.mu.Unlock()

	t.lastStreamID = emptyStreamID

	if len(msgs) == 1 {
		t.lastStreamID = msgs[0].ID
		if id, ok := msgs[0].Values[fieldID].(string); ok {
			t.lastEventID = id
		}
	}

	t.bootstrapped.Store(true)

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

// errInvalidEntry is returned for stream entries that are not well-formed updates.
var errInvalidEntry = errors.New("opencure: invalid stream entry")

// validProtocolString reports whether s is valid UTF-8 without control or
// Unicode format characters, the constraint Mercure puts on ids, event types
// and topics. Entries are checked when read back because anyone with write
// access to Redis can add them: a CR or LF in an id or type would otherwise
// inject fields into subscribers' event streams.
func validProtocolString(s string) bool {
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			return false
		}

		if r <= 0x1F || (r >= 0x7F && r <= 0x9F) || unicode.Is(unicode.Cf, r) {
			return false
		}

		i += size
	}

	return true
}

func decodeMessage(msg redis.XMessage) (*mercure.Update, error) {
	raw, ok := msg.Values[fieldUpdate].(string)
	if !ok {
		return nil, fmt.Errorf("%w %s: no %q field", errInvalidEntry, msg.ID, fieldUpdate)
	}

	var w wireUpdate
	if err := json.Unmarshal([]byte(raw), &w); err != nil {
		return nil, fmt.Errorf("%w %s: %w", errInvalidEntry, msg.ID, err)
	}

	if w.ID == "" || !validProtocolString(w.ID) || !validProtocolString(w.Type) || len(w.Topics) == 0 {
		return nil, fmt.Errorf("%w %s: malformed id, type or topics", errInvalidEntry, msg.ID)
	}

	for _, topic := range w.Topics {
		if !validProtocolString(topic) {
			return nil, fmt.Errorf("%w %s: malformed topic", errInvalidEntry, msg.ID)
		}
	}

	return &mercure.Update{
		Event:   mercure.Event{ID: w.ID, Type: w.Type, Retry: w.Retry, Data: w.Data},
		Topics:  w.Topics,
		Private: w.Private,
	}, nil
}

func (t *RedisTransport) logInvalidEntry(ctx context.Context, err error) {
	if t.logger.Enabled(ctx, slog.LevelError) {
		t.logger.LogAttrs(ctx, slog.LevelError, "Skipping invalid stream entry",
			slog.String("stream", t.stream), slog.Any("error", err))
	}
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

	if t.presence != nil {
		t.presence.add(&s.Subscriber)
	}

	if s.RequestLastEventIDSet {
		if err := t.dispatchHistory(ctx, s, toStreamID); err != nil {
			return err
		}
	}

	s.Ready(ctx)

	return nil
}

// historyScanLimit bounds the number of entries searched for a Last-Event-ID.
func (t *RedisTransport) historyScanLimit() int64 {
	if t.maxLength > t.minScan {
		return t.maxLength
	}

	return t.minScan
}

// dispatchHistory replays the updates following s.RequestLastEventID, up to
// and including toStreamID. It always calls s.HistoryDispatched exactly once.
func (t *RedisTransport) dispatchHistory(ctx context.Context, s *mercure.LocalSubscriber, toStreamID string) error {
	// Empty stream, or Redis not reached yet: there is no history to replay.
	if toStreamID == "" || toStreamID == emptyStreamID {
		s.HistoryDispatched(mercure.EarliestLastEventID)

		return nil
	}

	earliest := s.RequestLastEventID == mercure.EarliestLastEventID

	target := s.RequestLastEventID
	if earliest {
		target = ""
	}

	start, err := historyStartScript.Run(ctx, t.client, []string{t.stream},
		toStreamID, target, t.historyScanLimit(), historyPageSize).Text()

	if errors.Is(err, redis.Nil) {
		// Nothing replayed: "earliest" tells the subscriber to re-fetch state.
		s.HistoryDispatched(mercure.EarliestLastEventID)

		if t.logger.Enabled(ctx, slog.LevelInfo) {
			t.logger.LogAttrs(ctx, slog.LevelInfo, "Can't find requested LastEventID",
				slog.String("last_event_id", s.RequestLastEventID))
		}

		return nil
	}

	responseLastEventID := s.RequestLastEventID // Known to the subscriber: echoing it is no disclosure.
	if earliest {
		responseLastEventID = mercure.EarliestLastEventID
	}

	if err != nil {
		s.HistoryDispatched(responseLastEventID)

		return fmt.Errorf("opencure: locating history in stream %q: %w", t.stream, err)
	}

	err = t.replay(ctx, s, start, toStreamID)

	s.HistoryDispatched(responseLastEventID)

	return err
}

// replay dispatches the entries from start to end (inclusive) matching s, a
// page at a time, until the subscriber can take no more.
func (t *RedisTransport) replay(ctx context.Context, s *mercure.LocalSubscriber, start, end string) error {
	for {
		msgs, err := t.client.XRangeN(ctx, t.stream, start, end, historyPageSize).Result()
		if err != nil {
			return fmt.Errorf("opencure: reading history of stream %q: %w", t.stream, err)
		}

		for _, msg := range msgs {
			u, err := decodeMessage(msg)
			if err != nil {
				t.logInvalidEntry(ctx, err)

				continue
			}

			if s.Match(u) && !s.Dispatch(ctx, u, true) {
				return nil // Disconnected, typically because its buffer is full.
			}
		}

		if int64(len(msgs)) < historyPageSize {
			return nil
		}

		start = "(" + msgs[len(msgs)-1].ID
	}
}

// RemoveSubscriber removes a subscriber from the transport.
func (t *RedisTransport) RemoveSubscriber(_ context.Context, s *mercure.LocalSubscriber) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	t.mu.Lock()
	t.subscribers.Remove(s)
	t.mu.Unlock()

	if t.presence != nil {
		t.presence.remove(&s.Subscriber)
	}

	return nil
}

// localSubscribers returns the subscribers connected to this instance.
func (t *RedisTransport) localSubscribers() []*mercure.Subscriber {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var subscribers []*mercure.Subscriber

	t.subscribers.Walk(0, func(s *mercure.LocalSubscriber) bool {
		subscribers = append(subscribers, &s.Subscriber)

		return true
	})

	return subscribers
}

// GetSubscribers returns the last event ID and the active subscribers. With
// presence enabled they include the subscribers of every live instance;
// otherwise only those connected to this instance.
func (t *RedisTransport) GetSubscribers(ctx context.Context) (string, []*mercure.Subscriber, error) {
	t.mu.RLock()
	lastEventID := t.lastEventID
	tms := t.topicMatcherStore
	t.mu.RUnlock()

	subscribers := t.localSubscribers()

	if t.presence == nil {
		return lastEventID, subscribers, nil
	}

	remote, err := t.presence.remote(ctx, tms)
	if err != nil {
		return "", nil, err
	}

	return lastEventID, append(subscribers, remote...), nil
}

// SetTopicMatcherStore receives the hub's TopicMatcherStore, used for the
// subscribers reconstructed from other instances.
func (t *RedisTransport) SetTopicMatcherStore(store *mercure.TopicMatcherStore) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.topicMatcherStore = store
}

// readLoop tails the stream and fans entries out to local subscribers until ctx is canceled.
func (t *RedisTransport) readLoop(ctx context.Context) {
	defer close(t.done)

	backoff := 100 * time.Millisecond

	wait := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}

		backoff = min(backoff*2, maxBackoff)

		return true
	}

	for {
		t.lastLoop.Store(time.Now().UnixNano())

		if !t.bootstrapped.Load() {
			if err := t.bootstrap(ctx); err != nil {
				if ctx.Err() != nil || !wait() {
					return
				}

				continue
			}

			if t.logger.Enabled(ctx, slog.LevelInfo) {
				t.logger.LogAttrs(ctx, slog.LevelInfo, "Connected to Redis", slog.String("stream", t.stream))
			}
		}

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

			if !wait() {
				return
			}

			continue
		}

		backoff = 100 * time.Millisecond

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
			t.logInvalidEntry(ctx, err)

			continue
		}

		t.lastEventID = u.ID

		for _, s := range t.subscribers.MatchAny(u) {
			s.Dispatch(ctx, u, false)
		}
	}
}

// Ready reports whether the transport is connected to Redis and Redis answers a PING.
func (t *RedisTransport) Ready(ctx context.Context) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	if !t.bootstrapped.Load() {
		return fmt.Errorf("opencure: not connected to redis yet (stream %q)", t.stream)
	}

	if err := t.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("opencure: redis unreachable: %w", err)
	}

	return nil
}

// Live reports an error when the read loop has stalled for more than a minute.
//
// A Redis outage alone does not fail it: restarting the process would not
// bring Redis back, and with the hub embedded in an application server it
// would restart the application too. Ready reports outages instead.
func (t *RedisTransport) Live(_ context.Context) error {
	if t.isClosed() {
		return mercure.ErrClosedTransport
	}

	if since := time.Since(time.Unix(0, t.lastLoop.Load())); since > liveTimeout {
		return fmt.Errorf("opencure: read loop of stream %q stalled for %s", t.stream, since.Round(time.Second))
	}

	return nil
}

// Close stops the read loop, disconnects local subscribers and closes the Redis client.
func (t *RedisTransport) Close(_ context.Context) (err error) {
	t.closedOnce.Do(func() {
		close(t.closed)
		t.cancel()

		if t.presence != nil {
			t.presence.close()
		}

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

	_ mercure.TransportTopicMatcherStore = (*RedisTransport)(nil)
)
