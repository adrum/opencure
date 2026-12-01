package opencure

import (
	"testing"

	"github.com/adrum/opencure/transport"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnmarshalCaddyfile(t *testing.T) {
	t.Parallel()

	d := caddyfile.NewTestDispenser(`redis {
		url redis://:secret@redis:6379/2
		mode sentinel
		stream app-mercure
		max_length 100000
	}`)

	var r Redis
	require.NoError(t, r.UnmarshalCaddyfile(d))

	assert.Equal(t, "redis://:secret@redis:6379/2", r.URL)
	assert.Equal(t, transport.ModeSentinel, r.Mode)
	assert.Equal(t, "app-mercure", r.Stream)
	assert.Equal(t, int64(100000), r.MaxLength)
}

func TestUnmarshalCaddyfileErrors(t *testing.T) {
	t.Parallel()

	for name, input := range map[string]string{
		"unknown option":     "redis {\n foo bar\n}",
		"missing url":        "redis {\n url\n}",
		"invalid max_length": "redis {\n max_length lots\n}",
		"unknown mode":       "redis {\n mode replicated\n}",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var r Redis
			require.Error(t, r.UnmarshalCaddyfile(caddyfile.NewTestDispenser(input)))
		})
	}
}
