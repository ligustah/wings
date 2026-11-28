package gcp

import (
	"os"
	"path/filepath"
	"testing"
)

func TestInferProject(t *testing.T) {
	key := filepath.Join(t.TempDir(), "key.json")
	if err := os.WriteFile(key, []byte(`{"type":"service_account","project_id":"from-key"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name              string
		cloud, sdk, creds string
		want              string
	}{
		{"nothing set", "", "", "", ""},
		{"key file", "", "", key, "from-key"},
		{"sdk variable over key", "", "from-sdk", key, "from-sdk"},
		{"GOOGLE_CLOUD_PROJECT first", "from-env", "from-sdk", key, "from-env"},
		{"unreadable key", "", "", filepath.Join(t.TempDir(), "missing.json"), ""},
	}
	for _, c := range cases {
		t.Setenv("GOOGLE_CLOUD_PROJECT", c.cloud)
		t.Setenv("CLOUDSDK_CORE_PROJECT", c.sdk)
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", c.creds)
		if got := inferProject(); got != c.want {
			t.Errorf("%s: inferProject() = %q, want %q", c.name, got, c.want)
		}
	}
}
