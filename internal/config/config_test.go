package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "focal-log.yaml")
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoad_ParsesServices(t *testing.T) {
	path := writeConfig(t, `
services:
  - name: api
    path: /var/log/api.log
  - name: worker
    path: /var/log/worker.log
`)
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Services) != 2 {
		t.Fatalf("services = %d, want 2", len(c.Services))
	}
	if c.Services[0].Name != "api" || c.Services[0].Path != "/var/log/api.log" {
		t.Fatalf("services[0] = %+v", c.Services[0])
	}
}

func TestLoad_RejectsMissingFields(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"no name", "services:\n  - path: /tmp/a.log\n", "name is required"},
		{"no path", "services:\n  - name: api\n", "path is required"},
		{"duplicate name", "services:\n  - name: api\n    path: /tmp/a.log\n  - name: api\n    path: /tmp/b.log\n", "duplicate service name"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tc.body))
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestLoad_MissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "nope.yaml")); err == nil {
		t.Fatal("expected error for missing file")
	}
}
