// Package config loads the focal-log.yaml service list. Only file-tail
// services need declaring; Docker containers are auto-discovered.
package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Services []Service `yaml:"services"`
}

type Service struct {
	Name string `yaml:"name"`
	Path string `yaml:"path"`
}

// Load reads and validates the config at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}

	var c Config
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}

	seen := make(map[string]bool)
	for i, s := range c.Services {
		if s.Name == "" {
			return nil, fmt.Errorf("config: services[%d]: name is required", i)
		}
		if s.Path == "" {
			return nil, fmt.Errorf("config: service %q: path is required", s.Name)
		}
		if seen[s.Name] {
			return nil, fmt.Errorf("config: duplicate service name %q", s.Name)
		}
		seen[s.Name] = true
	}
	return &c, nil
}
