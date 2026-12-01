# opencure

A Redis transport for the [Mercure](https://mercure.rocks) hub, so several hub
replicas can share updates and history.

The open-source Mercure build, which FrankenPHP bundles, only ships the `local`
and `bolt` transports. Neither shares state between nodes, so an update
published on one replica never reaches subscribers connected to another.
opencure adds a `redis` transport, backed by Redis Streams, that you compile
into Mercure or FrankenPHP as a Caddy module.

> opencure is an independent project. It is not affiliated with, endorsed by,
> or supported by Mercure.rocks.

## Compatibility

- Mercure v1.1.x (protocol 1.0), as bundled with FrankenPHP 1.13
- Caddy v2.11
- Redis 6.2 or later, or Valkey

## Building

Caddy modules are compiled in: Go has no runtime plugin loading that Caddy
supports, so you build a binary that includes opencure with
[xcaddy](https://github.com/caddyserver/xcaddy).

xcaddy fetches `github.com/adrum/opencure` through the Go module proxy. Append
a version to pin it (`--with github.com/adrum/opencure@v0.1.0`), or point it at
a local checkout to build unreleased changes
(`--with github.com/adrum/opencure=/path/to/opencure`; in a Docker build, copy
the checkout into the builder stage first).

### Standalone Mercure hub

```console
xcaddy build \
    --with github.com/dunglas/mercure/caddy@v1.1.6 \
    --with github.com/adrum/opencure
```

### FrankenPHP Docker image

This follows FrankenPHP's
[documented recipe for extra Caddy modules](https://frankenphp.dev/docs/docker/#how-to-install-more-caddy-modules).
Pin the builder and runner tags to the FrankenPHP and PHP versions you use.

```dockerfile
FROM dunglas/frankenphp:builder AS builder

COPY --from=caddy:builder /usr/bin/xcaddy /usr/bin/xcaddy

RUN CGO_ENABLED=1 \
    XCADDY_SETCAP=1 \
    XCADDY_GO_BUILD_FLAGS="-ldflags='-w -s' -tags=nobadger,nomysql,nopgx,deprecated_topic,deprecated_claim" \
    CGO_CFLAGS=$(php-config --includes) \
    CGO_LDFLAGS="$(php-config --ldflags) $(php-config --libs)" \
    xcaddy build \
        --output /usr/local/bin/frankenphp \
        --with github.com/dunglas/frankenphp=./ \
        --with github.com/dunglas/frankenphp/caddy=./caddy/ \
        --with github.com/dunglas/caddy-cbrotli \
        --with github.com/dunglas/mercure/caddy \
        --with github.com/dunglas/vulcain/caddy \
        --with github.com/adrum/opencure

FROM dunglas/frankenphp AS runner

COPY --from=builder /usr/local/bin/frankenphp /usr/local/bin/frankenphp
```

### FrankenPHP static binary

FrankenPHP's static builder takes extra modules through `XCADDY_ARGS`. Setting
it replaces the default module list, so list Mercure, Vulcain and cbrotli too:

```console
docker run --rm -v "$PWD/output:/output" -e OUTPUT_DIR=/output \
  -e XCADDY_ARGS="--with github.com/dunglas/caddy-cbrotli --with github.com/dunglas/mercure/caddy --with github.com/dunglas/vulcain/caddy --with github.com/adrum/opencure" \
  dunglas/frankenphp:static-builder-musl
```

Check that the module is present with `frankenphp list-modules | grep mercure`
(or `caddy list-modules`). It is listed as `http.handlers.mercure.redis`.

## Configuration

Select the transport inside the `mercure` directive:

```caddyfile
mercure {
	# issuer, anonymous, etc.
	transport redis {
		url {$REDIS_URL}
		stream mercure
		max_length 10000
	}
}
```

| Option       | Default   | Description                                                                                                  |
| ------------ | --------- | ------------------------------------------------------------------------------------------------------------ |
| `url`        | required  | `redis://[[user]:password@]host[:port][/db]`, or `rediss://` for TLS. See below for Sentinel and Cluster.    |
| `mode`       | `standalone` | `standalone`, `sentinel` or `cluster`                                                                     |
| `stream`     | `mercure` | Stream key shared by every replica of one hub. Use a different key for each app sharing a Redis server.      |
| `max_length` | `10000`   | Approximate number of updates kept as history (`XADD MAXLEN ~`). A negative value disables trimming.         |

### Sentinel and Cluster

With `mode sentinel`, the URL points at a Sentinel and names the primary with
`master_name`. Add more Sentinels as `addr` parameters. The userinfo holds the
Sentinel credentials; the primary's go in the `username` and `password`
parameters. The transport follows failovers.

```caddyfile
transport redis {
	mode sentinel
	url redis://sentinel-0:26379/3?master_name=mymaster&addr=sentinel-1:26379&addr=sentinel-2:26379&password={$REDIS_PASSWORD}
}
```

With `mode cluster`, the URL points at any node, with more seed nodes as `addr`
parameters. Redis Cluster has no database numbers. The stream is a single key,
so it lives on one shard: Cluster support lets opencure run against a clustered
Redis, it does not spread the stream's load.

```caddyfile
transport redis {
	mode cluster
	url redis://:{$REDIS_PASSWORD}@redis-0:6379?addr=redis-1:6379&addr=redis-2:6379
}
```

All modes accept go-redis's connection parameters, such as `dial_timeout`,
`read_timeout` and `pool_size`.

### Shared Redis servers

If the Redis server is shared with your application, give Mercure its own
database number (for example `redis://redis:6379/3`). Otherwise a Laravel
`cache:clear` or any `FLUSHDB` on that database deletes the stream: the hubs
keep working, but clients lose the history they need to catch up.

Every replica of a hub must use the same `url` and `stream`. Replicas also need
the same `issuer` keys, and, behind a load balancer, the same
`resource_identifier`, so a token minted for the hub is accepted by any replica.

The hub starts even when Redis is unreachable, and keeps retrying in the
background. With FrankenPHP this means a Redis outage never stops the PHP
application from booting. The admin API's health endpoints report the state:

- `/mercure/health/ready` fails until the transport has connected, and
  whenever Redis does not answer a `PING`. Use it as the readiness probe so
  traffic only reaches replicas that can deliver updates.
- `/mercure/health/live` fails only if the transport's read loop stalls. A
  Redis outage does not fail it, because restarting the process would not
  bring Redis back.

## How it works

- `Dispatch` appends the update to the stream with `XADD`.
- Each replica tails the stream with a blocking `XREAD` and delivers entries to
  its own subscribers. The publishing replica does the same rather than
  delivering directly, so every replica delivers updates in the same order.
- On subscribe, the transport records the stream position it has delivered up
  to, replays the requested history up to that position from the stream, and
  holds newer updates until the replay is done. A reconnect with
  `Last-Event-ID` therefore sees every missed update exactly once.
- `Last-Event-ID: earliest` replays the retained history.
- The requested `Last-Event-ID` is located inside Redis by a Lua script, so an
  unknown ID costs one script call rather than a transfer of the history. The
  replay then streams entries a page at a time and stops as soon as the
  subscriber's buffer is full.
- If the read loop loses Redis it retries with backoff from its last position,
  so updates published during a short outage are delivered once it reconnects.

### Subscription API

When the hub's `subscriptions` directive is on, each replica also publishes its
subscribers to a Redis hash, `<stream>:subscribers`. The subscription API
(`/.well-known/mercure/subscriptions`) on any replica then lists the
subscribers of every replica, with their payloads. Subscription events go
through the stream like any update, so every replica emits them.

- Replicas refresh their entry every 10 seconds. A replica that stops without
  cleaning up, such as after a crash, drops out of the listing after 30
  seconds, and its entries are deleted by the next replica that reads them.
- Subscriber changes are written asynchronously, so a new subscriber can take a
  moment to appear on other replicas. After Redis loses data (a restart without
  persistence), each replica rewrites its entries on its next refresh.
- Without the `subscriptions` directive nothing is written to the hash.

## Security

- Anyone who can write to the Redis stream can publish to any topic, private
  topics included, bypassing the hub's JWT checks. Treat Redis write access as
  equivalent to the publisher key: keep Redis off public networks and require a
  password or ACL user.
- Entries read back from Redis are validated: entries whose ID, type or topics
  contain control characters, or that are not well-formed updates, are skipped
  and logged. This stops a forged entry from injecting fields into
  subscribers' event streams.
- The Redis URL, password included, is part of the Caddy configuration, which
  Caddy's admin API serves (on localhost by default).
- History replay is bounded like the bolt transport's: a subscriber asking for
  `earliest` or an old ID makes the hub read at most `max(max_length, 10000)`
  entries from Redis, fewer once its buffer fills.

## Limitations

- A requested `Last-Event-ID` is searched for among the last
  `max(max_length, 10000)` entries. If it is not found the hub answers with
  `earliest`, telling the client to fetch the current state. If an ID was
  reused, its most recent occurrence is used.
- As with the bolt transport, a replay of more than about 1,000 matching
  updates disconnects the subscriber, because Mercure buffers that many updates
  per subscriber.

## Development

The integration tests need a Redis server and are skipped without one:

```console
OPENCURE_REDIS_URL=redis://127.0.0.1:6379/0 go test -race ./...
```

Each test uses its own stream and deletes it afterwards. To run them against
Sentinel or Cluster, set `OPENCURE_REDIS_MODE` to `sentinel` or `cluster` and
`OPENCURE_REDIS_URL` to a URL in the matching form. One test, which simulates
Redis starting late with a TCP proxy, runs in standalone mode only.

## License

AGPL-3.0, like the Mercure hub it links into. Under section 13 of the AGPL,
users who interact with a modified version over a network must be able to get
its source. See [LICENSE](LICENSE) and [COPYRIGHT](COPYRIGHT).
