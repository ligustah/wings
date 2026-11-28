package gcp

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/api/option"
)

// fakeCompute answers every instance insert with refuse, and counts the inserts.
func fakeCompute(t *testing.T, refuse func(w http.ResponseWriter, r *http.Request)) (*gcpProvisioner, *atomic.Int32) {
	t.Helper()
	var inserts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/instances"):
			inserts.Add(1)
			refuse(w, r)
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/operations/quota"):
			io.WriteString(w, `{"name":"quota","status":"DONE","httpErrorStatusCode":403,"httpErrorMessage":"FORBIDDEN",`+
				`"error":{"errors":[{"code":"QUOTA_EXCEEDED","message":"Quota 'CPUS_PER_VM_FAMILY' exceeded."}]}}`)
		default:
			io.WriteString(w, `{"name":"done","status":"DONE"}`)
		}
	}))
	t.Cleanup(srv.Close)
	p := New(Config{
		Project: "p", Zone: "z", MachineType: "c3d-highcpu-8",
		ClientOptions: []option.ClientOption{option.WithEndpoint(srv.URL), option.WithoutAuthentication()},
		Logger:        slog.New(slog.DiscardHandler),
	}).(*gcpProvisioner)
	return p, &inserts
}

// THE POINT: a zone that does not offer the machine type is asked once, not on
// every scale-up: each ask is a round trip before the chain reaches a zone that
// can supply it.
func TestAZoneWithoutTheMachineTypeIsNotAskedAgain(t *testing.T) {
	p, inserts := fakeCompute(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"code":400,"message":"Invalid value for field 'resource.machineType': `+
			`'zones/z/machineTypes/c3d-highcpu-8'. Machine type with name 'c3d-highcpu-8' does not exist in zone 'z'.",`+
			`"errors":[{"reason":"invalid","message":"does not exist"}]}}`)
	})
	for range 3 {
		if got, err := p.Provision(t.Context(), []string{"a"}); err == nil || len(got) != 0 {
			t.Fatalf("Provision = %d machines, %v; want none and an error", len(got), err)
		}
	}
	if n := inserts.Load(); n != 1 {
		t.Fatalf("%d inserts; want the zone asked once", n)
	}
}

// THE POINT: a zone out of quota is passed over for a while, then asked again,
// since quota frees as machines are released.
func TestAZoneOutOfQuotaIsPassedOverForAWhile(t *testing.T) {
	p, inserts := fakeCompute(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"name":"quota","status":"RUNNING"}`)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for range 2 {
		if _, err := p.Provision(ctx, []string{"a"}); err == nil {
			t.Fatal("Provision succeeded against a zone out of quota")
		}
	}
	if n := inserts.Load(); n != 1 {
		t.Fatalf("%d inserts; want one while the zone is passed over", n)
	}

	p.mu.Lock()
	p.refusedUntil = time.Now().Add(-time.Second)
	p.mu.Unlock()
	if _, err := p.Provision(ctx, []string{"a"}); err == nil {
		t.Fatal("Provision succeeded against a zone out of quota")
	}
	if n := inserts.Load(); n != 2 {
		t.Fatalf("%d inserts; want the zone asked again once its pass ran out", n)
	}
}
