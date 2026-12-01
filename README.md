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
| `url`        | required  | `redis://[[user]:password@]host[:port][/db]`, or `rediss://` for TLS                                         |
| `stream`     | `mercure` | Stream key shared by every replica of one hub. Use a different key for each app sharing a Redis server.      |
| `max_length` | `10000`   | Approximate number of updates kept as history (`XADD MAXLEN ~`). A negative value disables trimming.         |

Every replica of a hub must use the same `url` and `stream`. Replicas also need
the same `issuer` keys, and, behind a load balancer, the same
`resource_identifier`, so a token minted for the hub is accepted by any replica.

The admin API's `/mercure/health/ready` and `/mercure/health/live` endpoints
report the transport's state: ready fails while Redis does not answer a `PING`,
live fails once the stream has been unreadable for a minute.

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
- If the read loop loses Redis it retries with backoff from its last position,
  so updates published during a short outage are delivered once it reconnects.

## Limitations

- The subscription API (`/.well-known/mercure/subscriptions`) lists only the
  subscribers connected to the replica that answers. Subscription events are
  published through the stream, so every replica still receives them.
- A requested `Last-Event-ID` is searched for among the last
  `max(max_length, 10000)` entries. If it is not found the hub answers with
  `earliest`, telling the client to fetch the current state. If an ID was
  reused, its most recent occurrence is used.
- As with the bolt transport, a replay of more than about 1,000 matching
  updates disconnects the subscriber, because Mercure buffers that many updates
  per subscriber.
- Redis Cluster and Sentinel URLs are not supported yet.

## Development

The integration tests need a Redis server and are skipped without one:

```console
OPENCURE_REDIS_URL=redis://127.0.0.1:6379/0 go test -race ./...
```

Each test uses its own stream and deletes it afterwards.

## License

AGPL-3.0, like the Mercure hub it links into. Under section 13 of the AGPL,
users who interact with a modified version over a network must be able to get
its source. See [LICENSE](LICENSE) and [COPYRIGHT](COPYRIGHT).
