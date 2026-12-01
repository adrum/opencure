package transport

import (
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Mode selects how the transport connects to Redis.
type Mode string

const (
	// ModeStandalone connects to a single Redis server.
	ModeStandalone Mode = "standalone"

	// ModeSentinel discovers the primary through Redis Sentinel and follows
	// failovers.
	ModeSentinel Mode = "sentinel"

	// ModeCluster connects to a Redis Cluster.
	ModeCluster Mode = "cluster"
)

// NewClient creates a Redis client for the given mode from a URL. An empty
// mode means ModeStandalone.
//
//   - standalone: redis://[[user]:password@]host[:port][/db], or rediss:// for TLS.
//   - sentinel: redis://[[user]:password@]sentinel-host[:port][/db]?master_name=NAME
//     with more sentinels as addr=host:port parameters. The userinfo holds the
//     Sentinel credentials; the primary's are the username and password
//     parameters.
//   - cluster: redis://[[user]:password@]host[:port] with more seed nodes as
//     addr=host:port parameters. Redis Cluster has no database numbers.
//
// Other parameters (dial_timeout, read_timeout, pool_size, ...) are those
// documented for go-redis's ParseURL, ParseFailoverURL and ParseClusterURL.
// The client honors context deadlines, which the transport relies on.
func NewClient(mode Mode, url string) (redis.UniversalClient, error) { //nolint:ireturn
	switch mode {
	case "", ModeStandalone:
		opts, err := redis.ParseURL(url)
		if err != nil {
			return nil, fmt.Errorf("opencure: invalid redis url: %w", err)
		}

		opts.ContextTimeoutEnabled = true

		return redis.NewClient(opts), nil

	case ModeSentinel:
		opts, err := redis.ParseFailoverURL(url)
		if err != nil {
			return nil, fmt.Errorf("opencure: invalid redis sentinel url: %w", err)
		}

		if opts.MasterName == "" {
			return nil, fmt.Errorf("opencure: the redis sentinel url requires a master_name parameter")
		}

		opts.ContextTimeoutEnabled = true

		return redis.NewFailoverClient(opts), nil

	case ModeCluster:
		opts, err := redis.ParseClusterURL(url)
		if err != nil {
			return nil, fmt.Errorf("opencure: invalid redis cluster url: %w", err)
		}

		opts.ContextTimeoutEnabled = true

		return redis.NewClusterClient(opts), nil

	default:
		return nil, fmt.Errorf("opencure: unknown redis mode %q (want standalone, sentinel or cluster)", mode)
	}
}
