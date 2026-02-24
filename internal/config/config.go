package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

type App struct {
	Addr       string `json:"addr"`
	WindowSize int    `json:"window_size"`
}

func Default() App {
	return App{
		Addr:       ":8080",
		WindowSize: 6,
	}
}

func LoadFromFile(path string) (App, error) {
	if strings.TrimSpace(path) == "" {
		path = "config.json"
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		return App{}, fmt.Errorf("read config file %q: %w", path, err)
	}

	cfg := Default()
	var fileCfg App
	if err := json.Unmarshal(raw, &fileCfg); err != nil {
		return App{}, fmt.Errorf("parse config file %q: %w", path, err)
	}

	if strings.TrimSpace(fileCfg.Addr) != "" {
		cfg.Addr = strings.TrimSpace(fileCfg.Addr)
	}
	if fileCfg.WindowSize > 0 {
		cfg.WindowSize = fileCfg.WindowSize
	}

	return cfg, nil
}
