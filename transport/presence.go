package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dunglas/mercure"
	"github.com/redis/go-redis/v9"
)

// DefaultHeartbeatInterval is how often an instance refreshes its presence
// when none is configured. An instance is considered gone after three missed
// heartbeats.
const DefaultHeartbeatInterval = 10 * time.Second

const (
	presenceQueueSize = 4096
	// presenceCleanupTimeout bounds the removal of an instance's entries on Close.
	presenceCleanupTimeout = 2 * time.Second

	instancePrefix   = "i:"
	subscriberPrefix = "s:"
)

// presence publishes the subscribers connected to this instance to a Redis
// hash shared by all instances, so the subscription API can list every
// subscriber of the hub, whichever instance it is connected to.
//
// The hash holds two kinds of fields:
//
//	i:<instance>                 the instance's expiry, Unix milliseconds
//	s:<instance>:<subscriber id> the subscriber, as JSON
//
// Subscriber fields of an instance whose expiry has passed are ignored and
// removed by whoever reads them, so a crashed instance's subscribers disappear
// after three heartbeat intervals.
type presence struct {
	client   redis.UniversalClient
	logger   *slog.Logger
	key      string
	instance string
	interval time.Duration

	// local returns the subscribers currently connected to this instance.
	local func() []*mercure.Subscriber

	ops chan presenceOp
	// dirty is set when an operation was dropped or failed; the next
	// heartbeat then rewrites this instance's entries from scratch.
	dirty atomic.Bool

	stop chan struct{}
	done chan struct{}
	once sync.Once
}

type presenceOp struct {
	id   string
	data []byte // nil removes the subscriber
}

// remoteSubscriber is the JSON representation of a subscriber in the presence hash.
type remoteSubscriber struct {
	ID                     string                 `json:"id"`
	EscapedID              string                 `json:"escaped_id"`
	SubscribedMatchers     []mercure.TopicMatcher `json:"subscribed"`
	AllowedPrivateMatchers []mercure.TopicMatcher `json:"allowed_private,omitempty"`
	EscapedMatchers        []string               `json:"escaped"`
	SubscriptionPayloads   []any                  `json:"payloads,omitempty"`
}

func newPresence(client redis.UniversalClient, logger *slog.Logger, stream string, interval time.Duration, local func() []*mercure.Subscriber) *presence {
	b := make([]byte, 8)
	_, _ = rand.Read(b)

	if interval <= 0 {
		interval = DefaultHeartbeatInterval
	}

	p := &presence{
		client:   client,
		logger:   logger,
		key:      stream + ":subscribers",
		instance: hex.EncodeToString(b),
		interval: interval,
		local:    local,
		ops:      make(chan presenceOp, presenceQueueSize),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}

	// The first heartbeat publishes the instance and its subscribers.
	p.dirty.Store(true)

	go p.run()

	return p
}

func encodeSubscriber(s *mercure.Subscriber) ([]byte, error) {
	b, err := json.Marshal(remoteSubscriber{
		ID:                     s.ID,
		EscapedID:              s.EscapedID,
		SubscribedMatchers:     s.SubscribedMatchers,
		AllowedPrivateMatchers: s.AllowedPrivateMatchers,
		EscapedMatchers:        s.EscapedMatchers,
		SubscriptionPayloads:   s.SubscriptionPayloads,
	})
	if err != nil {
		return nil, fmt.Errorf("opencure: encoding subscriber: %w", err)
	}

	return b, nil
}

// add records a subscriber. It never blocks: when the queue is full, the next
// heartbeat resynchronizes instead.
func (p *presence) add(s *mercure.Subscriber) {
	data, err := encodeSubscriber(s)
	if err != nil {
		p.dirty.Store(true)

		return
	}

	p.enqueue(presenceOp{id: s.ID, data: data})
}

func (p *presence) remove(s *mercure.Subscriber) {
	p.enqueue(presenceOp{id: s.ID})
}

func (p *presence) enqueue(op presenceOp) {
	select {
	case p.ops <- op:
	default:
		p.dirty.Store(true)
	}
}

func (p *presence) subscriberField(id string) string {
	return subscriberPrefix + p.instance + ":" + id
}

// run applies operations in order and heartbeats until stop is closed.
func (p *presence) run() {
	defer close(p.done)

	ctx := context.Background()

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	p.heartbeat(ctx)

	for {
		select {
		case <-p.stop:
			return
		case op := <-p.ops:
			p.apply(ctx, op)
		case <-ticker.C:
			p.heartbeat(ctx)
		}
	}
}

func (p *presence) apply(ctx context.Context, op presenceOp) {
	if p.dirty.Load() {
		return // The next heartbeat rewrites everything anyway.
	}

	ctx, cancel := context.WithTimeout(ctx, p.interval)
	defer cancel()

	var err error
	if op.data == nil {
		err = p.client.HDel(ctx, p.key, p.subscriberField(op.id)).Err()
	} else {
		err = p.client.HSet(ctx, p.key, p.subscriberField(op.id), op.data).Err()
	}

	if err != nil {
		p.dirty.Store(true)
		p.logError(ctx, "Unable to update subscriber presence", err)
	}
}

func (p *presence) heartbeat(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, p.interval)
	defer cancel()

	expiry := time.Now().Add(3 * p.interval).UnixMilli()

	if err := p.client.HSet(ctx, p.key, instancePrefix+p.instance, expiry).Err(); err != nil {
		p.dirty.Store(true)
		p.logError(ctx, "Unable to refresh instance presence", err)

		return
	}

	if p.dirty.Swap(false) {
		if err := p.resync(ctx); err != nil {
			p.dirty.Store(true)
			p.logError(ctx, "Unable to resynchronize subscriber presence", err)
		}
	}
}

// resync replaces this instance's subscriber entries with the current ones.
// It runs on the worker goroutine, so queued operations apply after it and
// stay correct: an add rewrites an entry, a remove deletes one.
func (p *presence) resync(ctx context.Context) error {
	if err := p.deleteOwnSubscribers(ctx); err != nil {
		return err
	}

	values := make([]any, 0)

	for _, s := range p.local() {
		data, err := encodeSubscriber(s)
		if err != nil {
			return err
		}

		values = append(values, p.subscriberField(s.ID), data)
	}

	if len(values) == 0 {
		return nil
	}

	if err := p.client.HSet(ctx, p.key, values...).Err(); err != nil {
		return fmt.Errorf("opencure: writing subscriber presence: %w", err)
	}

	return nil
}

func (p *presence) deleteOwnSubscribers(ctx context.Context) error {
	iter := p.client.HScan(ctx, p.key, 0, subscriberPrefix+p.instance+":*", 500).Iterator()

	var fields []string

	for i := 0; iter.Next(ctx); i++ {
		if i%2 == 0 { // HSCAN yields field, value, field, value...
			fields = append(fields, iter.Val())
		}
	}

	if err := iter.Err(); err != nil {
		return fmt.Errorf("opencure: scanning subscriber presence: %w", err)
	}

	if len(fields) == 0 {
		return nil
	}

	if err := p.client.HDel(ctx, p.key, fields...).Err(); err != nil {
		return fmt.Errorf("opencure: deleting subscriber presence: %w", err)
	}

	return nil
}

// remote returns the subscribers connected to the other live instances, and
// removes the entries of instances that are gone.
func (p *presence) remote(ctx context.Context, tms *mercure.TopicMatcherStore) ([]*mercure.Subscriber, error) {
	all, err := p.client.HGetAll(ctx, p.key).Result()
	if err != nil {
		return nil, fmt.Errorf("opencure: reading subscriber presence: %w", err)
	}

	now := time.Now().UnixMilli()
	alive := make(map[string]bool)

	var stale []string

	for field, value := range all {
		instance, ok := strings.CutPrefix(field, instancePrefix)
		if !ok {
			continue
		}

		expiry, err := strconv.ParseInt(value, 10, 64)
		if err == nil && expiry > now {
			alive[instance] = true
		} else {
			stale = append(stale, field)
		}
	}

	var subscribers []*mercure.Subscriber

	for field, value := range all {
		rest, ok := strings.CutPrefix(field, subscriberPrefix)
		if !ok {
			continue
		}

		instance, _, _ := strings.Cut(rest, ":")
		if !alive[instance] {
			stale = append(stale, field)

			continue
		}

		if instance == p.instance {
			continue // Local subscribers come from memory.
		}

		var r remoteSubscriber
		if err := json.Unmarshal([]byte(value), &r); err != nil || len(r.EscapedMatchers) != len(r.SubscribedMatchers) {
			continue
		}

		s := mercure.NewSubscriber(p.logger, tms)
		s.ID = r.ID
		s.EscapedID = r.EscapedID
		// The fields are set directly, not with SetMatchers: payloads were
		// resolved from the subscriber's token on its own instance and
		// cannot be recomputed here.
		s.SubscribedMatchers = r.SubscribedMatchers
		s.AllowedPrivateMatchers = r.AllowedPrivateMatchers
		s.EscapedMatchers = r.EscapedMatchers
		s.SubscriptionPayloads = r.SubscriptionPayloads

		subscribers = append(subscribers, s)
	}

	if len(stale) > 0 {
		if err := p.client.HDel(ctx, p.key, stale...).Err(); err != nil {
			p.logError(ctx, "Unable to remove stale subscriber presence", err)
		}
	}

	return subscribers, nil
}

// close stops the worker and removes this instance's entries.
func (p *presence) close() {
	p.once.Do(func() {
		close(p.stop)
		<-p.done

		ctx, cancel := context.WithTimeout(context.Background(), presenceCleanupTimeout)
		defer cancel()

		if err := p.deleteOwnSubscribers(ctx); err == nil {
			_ = p.client.HDel(ctx, p.key, instancePrefix+p.instance).Err()
		}
	})
}

func (p *presence) logError(ctx context.Context, msg string, err error) {
	if p.logger.Enabled(ctx, slog.LevelError) {
		p.logger.LogAttrs(ctx, slog.LevelError, msg, slog.String("key", p.key), slog.Any("error", err))
	}
}
