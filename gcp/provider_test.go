package gcp

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ligustah/wings/cloud"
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

func TestFallbacksTryEachTypeInEveryZone(t *testing.T) {
	got := fallbacks(Config{Project: "p"}, cloud.SplitList("europe-west1-b, europe-west1-c"), cloud.SplitList("c3d-highcpu-16,c4-highcpu-16"))
	want := []string{
		"europe-west1-b/c3d-highcpu-16", "europe-west1-c/c3d-highcpu-16",
		"europe-west1-b/c4-highcpu-16", "europe-west1-c/c4-highcpu-16",
	}
	if len(got) != len(want) {
		t.Fatalf("%d fallbacks, want %d", len(got), len(want))
	}
	for i, c := range got {
		if c.Project != "p" || c.Zone+"/"+c.MachineType != want[i] {
			t.Errorf("fallback %d = %s/%s/%s, want p/%s", i, c.Project, c.Zone, c.MachineType, want[i])
		}
	}
	if one := fallbacks(Config{}, []string{"z"}, nil); len(one) != 1 || one[0].MachineType != "" {
		t.Errorf("no machine type: %+v, want one config leaving the default type", one)
	}
}
