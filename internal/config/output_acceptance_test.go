package config

import "testing"

// The long-output acceptance sweep spends a real long generation per newly added
// route member on the gateway's own schedule, so it has to be opt-in: a deployment
// that never asked for it must not call upstreams by itself.
func TestOutputAcceptanceIsOffByDefault(t *testing.T) {
	t.Setenv("METRICS_TOKEN", "metrics-test-token")
	t.Setenv("OUTPUT_ACCEPTANCE_ENABLED", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.OutputAcceptanceEnabled {
		t.Fatal("OutputAcceptanceEnabled defaults to true; the sweep must be opt-in")
	}
}

func TestOutputAcceptanceOptIn(t *testing.T) {
	t.Setenv("METRICS_TOKEN", "metrics-test-token")
	t.Setenv("OUTPUT_ACCEPTANCE_ENABLED", "true")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.OutputAcceptanceEnabled {
		t.Fatal("OUTPUT_ACCEPTANCE_ENABLED=true was not honoured")
	}
}

func TestOutputAcceptanceRejectsGarbage(t *testing.T) {
	t.Setenv("METRICS_TOKEN", "metrics-test-token")
	t.Setenv("OUTPUT_ACCEPTANCE_ENABLED", "yes-please")
	if _, err := Load(); err == nil {
		t.Fatal("expected an error for a non-boolean value")
	}
}
