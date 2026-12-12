package cmd

import (
	"fmt"
	"log/slog"
	"os"
)

// config is read from the environment only, so the same binary runs locally,
// in tests and on Fly.
type config struct {
	Port      string
	DBPath    string
	APIKey    string // Twelve Data; empty turns the live feed and daily data off
	EvalToken string // bearer token for POST /eval/ticks; empty rejects every call
	LogLevel  slog.Level
}

func loadConfig() (config, error) {
	c := config{
		Port:      envOr("PORT", "8080"),
		DBPath:    envOr("DB_PATH", "data/engine.db"),
		APIKey:    os.Getenv("TWELVEDATA_API_KEY"),
		EvalToken: os.Getenv("EVAL_TOKEN"),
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
