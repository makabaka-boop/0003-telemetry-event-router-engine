// Package config assembles runtime configuration from environment and flags.
package config

import (
	"flag"
	"fmt"
	"os"
	"time"
)

// Config holds all runtime settings.
type Config struct {
	HTTPAddr          string
	DBPath            string
	StaticDir         string
	SignSecret        string
	BreakerThreshold  int
	BreakerCooldown   time.Duration
	AlertDeadBand     time.Duration
	AlertRepeatWindow time.Duration
}

// Load reads configuration from environment variables and CLI flags.
// Flags take precedence over environment variables.
func Load() Config {
	cfg := Config{
		HTTPAddr:          envOr("HTTP_ADDR", ":8080"),
		DBPath:            envOr("DB_PATH", "data/telemetry.db"),
		StaticDir:         envOr("STATIC_DIR", "web"),
		SignSecret:        envOr("SIGN_SECRET", ""),
		BreakerThreshold:  envIntOr("BREAKER_THRESHOLD", 5),
		BreakerCooldown:   envDurOr("BREAKER_COOLDOWN", 30*time.Second),
		AlertDeadBand:     envDurOr("ALERT_DEAD_BAND", 5*time.Minute),
		AlertRepeatWindow: envDurOr("ALERT_REPEAT_WINDOW", 5*time.Minute),
	}
	flag.StringVar(&cfg.HTTPAddr, "addr", cfg.HTTPAddr, "HTTP listen address")
	flag.StringVar(&cfg.DBPath, "db", cfg.DBPath, "SQLite database file path")
	flag.StringVar(&cfg.StaticDir, "static", cfg.StaticDir, "directory for static frontend assets")
	flag.StringVar(&cfg.SignSecret, "sign-secret", cfg.SignSecret, "HMAC secret for forward target signatures")
	flag.IntVar(&cfg.BreakerThreshold, "breaker-threshold", cfg.BreakerThreshold, "consecutive failures before circuit opens")
	flag.DurationVar(&cfg.BreakerCooldown, "breaker-cooldown", cfg.BreakerCooldown, "circuit open cooldown")
	flag.DurationVar(&cfg.AlertDeadBand, "alert-dead-band", cfg.AlertDeadBand, "alert dead-band duration")
	flag.DurationVar(&cfg.AlertRepeatWindow, "alert-repeat-window", cfg.AlertRepeatWindow, "alert repeat suppression window")
	flag.Parse()
	return cfg
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envIntOr(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil {
			return n
		}
	}
	return def
}

func envDurOr(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
