package config

import (
	"os"
	"path/filepath"
	"testing"
)

func readConfigFrom(t *testing.T, doc string) Configuration {
	t.Helper()
	saved := Config
	t.Cleanup(func() { Config = saved })
	Config = Configuration{}
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	ReadConfig(path)
	return Config
}

func TestReadConfigNotifyLsdDefaultsToTrue(t *testing.T) {
	c := readConfigFrom(t, "lsd:\n    public_base_url: \"http://lsd\"\n")
	if !c.NotifyLsd {
		t.Error("NotifyLsd = false, want true when notify_lsd is omitted")
	}
}

func TestReadConfigNotifyLsdFalse(t *testing.T) {
	c := readConfigFrom(t, "notify_lsd: false\n")
	if c.NotifyLsd {
		t.Error("NotifyLsd = true, want false when notify_lsd is false")
	}
}
