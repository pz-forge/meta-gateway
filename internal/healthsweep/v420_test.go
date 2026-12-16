package healthsweep

import "testing"

func TestEffectiveIntervalAdaptive(t *testing.T) {
	base := Config{IntervalSeconds: 300, MaxIntervalSeconds: 900}
	cases := []struct {
		name   string
		cfg    Config
		streak int
		want   int
	}{
		{"base before streak", base, 0, 300},
		{"base at streak 2", base, 2, 300},
		{"double at streak 3", base, 3, 600},
		{"double at streak 5", base, 5, 600},
		{"cap at streak 6", base, 6, 900},
		{"cap stays", base, 50, 900},
		// Negative streak (consecutive failures) backs off identically.
		{"fail base at -2", base, -2, 300},
		{"fail double at -3", base, -3, 600},
		{"fail cap at -6", base, -6, 900},
		{"fail cap stays", base, -40, 900},
		{"disabled cap", Config{IntervalSeconds: 300, MaxIntervalSeconds: 0}, 10, 300},
		{"cap equal to base", Config{IntervalSeconds: 300, MaxIntervalSeconds: 300}, 10, 300},
		{"small cap clamps double", Config{IntervalSeconds: 300, MaxIntervalSeconds: 450}, 3, 450},
	}
	for _, tc := range cases {
		if got := effectiveInterval(tc.cfg, tc.streak); got != tc.want {
			t.Errorf("%s: effectiveInterval(%+v, %d) = %d, want %d", tc.name, tc.cfg, tc.streak, got, tc.want)
		}
	}
}

func TestSanitizeConfigMaxInterval(t *testing.T) {
	cfg := sanitizeConfig(Config{Enabled: true, IntervalSeconds: 300, MaxIntervalSeconds: 60})
	if cfg.MaxIntervalSeconds != 300 {
		t.Fatalf("max interval below base = %d, want clamped to 300", cfg.MaxIntervalSeconds)
	}
	cfg = sanitizeConfig(Config{Enabled: true, IntervalSeconds: 300, MaxIntervalSeconds: -5})
	if cfg.MaxIntervalSeconds != 0 {
		t.Fatalf("negative max interval = %d, want 0 (disabled)", cfg.MaxIntervalSeconds)
	}
}
