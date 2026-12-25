package events

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/posthog/posthog/livestream/configs"
	"github.com/stretchr/testify/require"
)

func TestRedisClientUsesConfiguredCredentials(t *testing.T) {
	server := miniredis.RunT(t)
	server.RequireAuth("sample-password")
	cfg := configs.RedisConfig{Address: server.Host(), Port: server.Port(), Username: "default", Password: "sample-password"}
	client, err := newRedisClient(cfg)
	require.NoError(t, err)
	client.Close()

	cfg.Password = "invalid"
	rejected, err := newRedisClient(cfg)
	require.Error(t, err)
	require.Nil(t, rejected)
}
