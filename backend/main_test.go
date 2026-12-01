package main

import (
	"testing"

	"go-duck-hybrid-test/config"
)

// TestConfigLoads is GO-DUCK's one generated test: it fails CI if application-dev.yml
// stops parsing, instead of only surfacing the problem when the container starts.
// Add your own *_test.go files alongside this one -- GO-DUCK never touches files
// that don't already exist, and won't overwrite this one once you customize it
// (see the preserve-needle mechanism documented in AGENTS.md).
func TestConfigLoads(t *testing.T) {
	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig() returned an error: %v", err)
	}
	if cfg == nil {
		t.Fatal("LoadConfig() returned a nil config")
	}
}
