package aws

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/aws/smithy-go"
)

// TestUserDataInstallsKey checks the cloud-init script creates the login user and
// writes exactly the run's key, base64-encoded as EC2 requires.
func TestUserDataInstallsKey(t *testing.T) {
	key := "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGq wings"
	raw, err := base64.StdEncoding.DecodeString(userData("wings", key))
	if err != nil {
		t.Fatalf("user data is not base64: %v", err)
	}
	script := string(raw)
	for _, want := range []string{"#!/bin/bash", "useradd -m -s /bin/bash wings", "/home/wings/.ssh/authorized_keys", key} {
		if !strings.Contains(script, want) {
			t.Errorf("user data missing %q:\n%s", want, script)
		}
	}
}

// TestTagsCarryNameAndLease checks every instance is tagged so Reattach can find
// it and a human can spot strays.
func TestTagsCarryNameAndLease(t *testing.T) {
	p := &offer{cfg: Config{Tags: map[string]string{"team": "wings"}}.withDefaults()}
	got := map[string]string{}
	for _, tag := range p.tags("wings-abc", "abc") {
		got[*tag.Key] = *tag.Value
	}
	if got["Name"] != "wings-abc" {
		t.Errorf("Name tag = %q, want wings-abc", got["Name"])
	}
	if got[leaseTag] != "abc" {
		t.Errorf("%s tag = %q, want abc", leaseTag, got[leaseTag])
	}
	if got["team"] != "wings" {
		t.Errorf("extra tag not carried: %v", got)
	}
}

// TestWithDefaults fills the fields a caller may leave blank.
func TestWithDefaults(t *testing.T) {
	c := Config{Region: "eu-west-1"}.withDefaults()
	if c.InstanceType == "" || c.DiskSizeGB == 0 || c.NamePrefix == "" || c.User == "" || c.BootTimeout == 0 || c.Logger == nil {
		t.Errorf("withDefaults left a field zero: %+v", c)
	}
}

// THE POINT: Graviton instance types take the arm64 worker, the rest amd64.
func TestGravitonTypesAreArm(t *testing.T) {
	for typ, want := range map[string]string{
		"c7g.xlarge":    "linux/arm64",
		"m7gd.2xlarge":  "linux/arm64",
		"t4g.medium":    "linux/arm64",
		"im4gn.large":   "linux/arm64",
		"a1.large":      "linux/arm64",
		"m5.xlarge":     "linux/amd64",
		"c7i.4xlarge":   "linux/amd64",
		"g5.xlarge":     "linux/amd64",
		"c6a.8xlarge":   "linux/amd64",
		"r7iz.2xlarge":  "linux/amd64",
		"g5g.2xlarge":   "linux/arm64",
		"x2gd.12xlarge": "linux/arm64",
	} {
		if got := platformOf(typ); got != want {
			t.Errorf("%s: %s, want %s", typ, got, want)
		}
	}
}

func codeErr(code string) error { return &smithy.GenericAPIError{Code: code} }

// TestIsNotFound recognizes EC2's missing-instance error and only that.
func TestIsNotFound(t *testing.T) {
	if !isNotFound(codeErr("InvalidInstanceID.NotFound")) {
		t.Error("did not recognize InvalidInstanceID.NotFound")
	}
	if isNotFound(errors.New("some other failure")) {
		t.Error("treated an unrelated error as not-found")
	}
	if isNotFound(codeErr("RequestLimitExceeded")) {
		t.Error("treated a throttle as not-found")
	}
}
