package cmd

import (
	"fmt"
	"log/slog"
	"os"
)

// config is read from the environment only, so the same binary runs locally,
// in tests and on Fly.
type config struct {
	Port     string
	DBPath   string
	APIKey   string // Twelve Data; empty turns the live feed and daily data off
	RESTURL  string // Twelve Data REST API; a load test points it at a fake
	WSURL    string // Twelve Data price WebSocket; a load test points it at a fake
	LogLevel slog.Level
}

func loadConfig() (config, error) {
	c := config{
		Port:    envOr("PORT", "8080"),
		DBPath:  envOr("DB_PATH", "data/engine.db"),
		APIKey:  os.Getenv("TWELVEDATA_API_KEY"),
		RESTURL: envOr("TWELVEDATA_REST_URL", "https://api.twelvedata.com"),
		WSURL:   envOr("TWELVEDATA_WS_URL", "wss://ws.twelvedata.com/v1/quotes/price"),
	}
	if err := c.LogLevel.UnmarshalText([]byte(envOr("LOG_LEVEL", "info"))); err != nil {
		return c, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	return c, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
