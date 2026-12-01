// Package opencure registers a Redis Streams transport for the Mercure hub as
// a Caddy module, so several hub instances can share updates and history.
//
// Build a binary that includes it with:
//
//	xcaddy build --with github.com/adrum/opencure
//
// and select it in the mercure directive of the Caddyfile:
//
//	transport redis {
//		url {$REDIS_URL}
//		stream mercure
//		max_length 10000
//	}
//
// opencure is an independent project, not affiliated with or endorsed by
// Mercure.rocks. It is licensed under the AGPL-3.0, like the Mercure hub.
package opencure

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"strconv"
	"time"

	"github.com/adrum/opencure/transport"
	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/dunglas/mercure"
	mercurecaddy "github.com/dunglas/mercure/caddy"
)

// connectTimeout bounds the first attempt to reach Redis during provisioning.
// An unreachable Redis does not fail provisioning: the transport keeps
// retrying in the background, so the server (and, with FrankenPHP, the PHP
// application) starts anyway, and the readiness check reports the outage.
const connectTimeout = 3 * time.Second

func init() { //nolint:gochecknoinits
	caddy.RegisterModule(&Redis{})
}

// Redis is the Caddy module providing the Redis Streams transport.
type Redis struct {
	// URL is the Redis connection URL: redis://[[user]:password@]host[:port][/db]
	// or rediss:// for TLS. See transport.NewClient for the Sentinel and
	// Cluster forms.
	URL string `json:"url,omitempty"`

	// Mode is standalone (the default), sentinel or cluster.
	Mode transport.Mode `json:"mode,omitempty"`

	// Stream is the Redis stream key shared by all hub instances.
	Stream string `json:"stream,omitempty"`

	// MaxLength is the approximate number of updates kept in the stream.
	// Zero selects the default (10000), a negative value disables trimming.
	MaxLength int64 `json:"max_length,omitempty"`

	transport    *transport.RedisTransport
	transportKey string
}

// CaddyModule returns the Caddy module information.
func (*Redis) CaddyModule() caddy.ModuleInfo {
	return caddy.ModuleInfo{
		ID:  "http.handlers.mercure.redis",
		New: func() caddy.Module { return new(Redis) },
	}
}

// GetTransport returns the provisioned transport.
func (r *Redis) GetTransport() mercure.Transport { //nolint:ireturn
	return r.transport
}

// Provision connects to Redis and starts the transport.
func (r *Redis) Provision(ctx caddy.Context) error {
	if r.URL == "" {
		return fmt.Errorf("opencure: the redis transport requires a url")
	}

	// Validate the URL now, so configuration errors fail provisioning.
	probe, err := transport.NewClient(r.Mode, r.URL)
	if err != nil {
		return err //nolint:wrapcheck
	}

	_ = probe.Close()

	// Subscriber presence is only needed by the subscriptions API.
	subscriptions, _ := ctx.Value(mercurecaddy.SubscriptionsContextKey).(bool)

	var key bytes.Buffer
	if err := gob.NewEncoder(&key).Encode(r); err != nil {
		return fmt.Errorf("opencure: computing transport key: %w", err)
	}

	hubName, _ := ctx.Value(mercurecaddy.HubNameContextKey).(string)
	key.WriteString(hubName)
	key.WriteString(fmt.Sprint(subscriptions))
	r.transportKey = key.String()

	cacheSize, _ := ctx.Value(mercurecaddy.SubscriberListCacheSizeContextKey).(int)

	destructor, _, err := mercurecaddy.TransportUsagePool.LoadOrNew(r.transportKey, func() (caddy.Destructor, error) {
		client, err := transport.NewClient(r.Mode, r.URL)
		if err != nil {
			return nil, err //nolint:wrapcheck
		}

		connectCtx, cancel := context.WithTimeout(ctx, connectTimeout)
		defer cancel()

		t, err := transport.NewRedisTransport(
			connectCtx,
			client,
			mercure.NewSubscriberList(cacheSize),
			ctx.Slogger(),
			transport.Options{Stream: r.Stream, MaxLength: r.MaxLength, Presence: subscriptions},
		)
		if err != nil {
			_ = client.Close()

			return nil, err
		}

		return mercurecaddy.TransportDestructor[*transport.RedisTransport]{Transport: t}, nil
	})
	if err != nil {
		return err //nolint:wrapcheck
	}

	r.transport = destructor.(mercurecaddy.TransportDestructor[*transport.RedisTransport]).Transport

	return nil
}

// Cleanup releases the pooled transport.
func (r *Redis) Cleanup() error {
	_, err := mercurecaddy.TransportUsagePool.Delete(r.transportKey)

	return err //nolint:wrapcheck
}

// UnmarshalCaddyfile sets up the transport from Caddyfile tokens.
func (r *Redis) UnmarshalCaddyfile(d *caddyfile.Dispenser) error {
	for d.Next() {
		for d.NextBlock(0) {
			switch d.Val() {
			case "url":
				if !d.NextArg() {
					return d.ArgErr()
				}

				r.URL = d.Val()

			case "mode":
				if !d.NextArg() {
					return d.ArgErr()
				}

				switch m := transport.Mode(d.Val()); m {
				case transport.ModeStandalone, transport.ModeSentinel, transport.ModeCluster:
					r.Mode = m
				default:
					return d.Errf("unknown redis mode %q (want standalone, sentinel or cluster)", d.Val())
				}

			case "stream":
				if !d.NextArg() {
					return d.ArgErr()
				}

				r.Stream = d.Val()

			case "max_length":
				if !d.NextArg() {
					return d.ArgErr()
				}

				n, err := strconv.ParseInt(d.Val(), 10, 64)
				if err != nil {
					return d.WrapErr(err)
				}

				r.MaxLength = n

			default:
				return d.Errf("unrecognized redis transport option %q", d.Val())
			}
		}
	}

	return nil
}

// Interface guards.
var (
	_ caddy.Provisioner      = (*Redis)(nil)
	_ caddy.CleanerUpper     = (*Redis)(nil)
	_ caddyfile.Unmarshaler  = (*Redis)(nil)
	_ mercurecaddy.Transport = (*Redis)(nil)
)
