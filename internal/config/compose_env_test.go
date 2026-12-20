package config

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"
)

// TestDockerComposePassesEveryEnvVar guards against config options the binary
// reads via env tags but docker-compose.yml never forwards into the container.
// Those settings can be written into .env and silently do nothing — which is
// how PROXY_LOG_RETENTION_DAYS, BACKUP_MAX_TOTAL_MB and friends drifted out of
// the compose file while the generated env-vars docs told operators to set them.
func TestDockerComposePassesEveryEnvVar(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docker-compose.yml"))
	if err != nil {
		t.Fatalf("read docker-compose.yml: %v", err)
	}
	// Upper-case `KEY:` lines cover every environment mapping in the compose
	// file (services + updater). We only assert containment, so the looser
	// match is fine.
	keyRE := regexp.MustCompile(`(?m)^\s+([A-Z][A-Z0-9_]+):`)
	composeKeys := map[string]bool{}
	for _, m := range keyRE.FindAllStringSubmatch(string(raw), -1) {
		composeKeys[m[1]] = true
	}
	if len(composeKeys) == 0 {
		t.Fatal("no environment keys parsed from docker-compose.yml")
	}

	cfgType := reflect.TypeOf(Config{})
	var missing []string
	total := 0
	for i := 0; i < cfgType.NumField(); i++ {
		field := cfgType.Field(i)
		if field.Type.Kind() == reflect.Struct {
			continue // Config has no nested struct fields today
		}
		envName := field.Tag.Get("env")
		if envName == "" {
			continue
		}
		total++
		if !composeKeys[envName] {
			missing = append(missing, envName)
		}
	}
	if total < 50 {
		t.Fatalf("only %d env-tagged fields discovered; reflection likely broke", total)
	}
	if len(missing) > 0 {
		t.Fatalf("docker-compose.yml does not forward %d env var(s), so setting them in .env has no effect: %v", len(missing), missing)
	}
}
