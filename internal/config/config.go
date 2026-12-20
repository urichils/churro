package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

type Config struct {
	Relay     string        `json:"relay"`
	MaxRTT    time.Duration `json:"max_rtt"`
	Keepalive time.Duration `json:"keepalive"`
	OutDir    string        `json:"out_dir"`
}

func Default() Config {
	return Config{
		Relay:     "127.0.0.1:9009",
		MaxRTT:    250 * time.Millisecond,
		Keepalive: 20 * time.Second,
		OutDir:    ".",
	}
}

func DefaultPath() string {
	dir, err := os.UserConfigDir()
	if err != nil {
		return ""
	}
	return filepath.Join(dir, "churro", "config.json")
}

func Load(path string) (Config, error) {
	cfg := Default()
	if path == "" {
		path = DefaultPath()
	}
	if path == "" {
		return cfg, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cfg, nil
		}
		return cfg, err
	}

	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, err
	}
	if cfg.Relay == "" {
		cfg.Relay = Default().Relay
	}
	if cfg.OutDir == "" {
		cfg.OutDir = Default().OutDir
	}
	return cfg, nil
}