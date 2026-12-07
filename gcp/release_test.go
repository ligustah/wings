package gcp

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"

	"github.com/ligustah/wings/cloud"
	"google.golang.org/api/option"
)

// THE POINT: a lease is released by its instance's name alone, one with no
// instance counts as released, and an API failure does not. An interrupt while
// GCP is taking an insert still has the insert land, so the delete finds it.
func TestReleaseGoesByName(t *testing.T) {
	var mu sync.Mutex
	made := map[string]bool{"w-kept": true}
	var during func()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		name := path.Base(r.URL.Path)
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/instances"):
			during()
			made["w-new"] = true
		case r.Method == http.MethodDelete && name == "w-broken":
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `{"error":{"code":403,"message":"no"}}`)
			return
		case r.Method == http.MethodDelete && !made[name]:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error":{"code":404,"message":"not found"}}`)
			return
		case r.Method == http.MethodDelete:
			delete(made, name)
		}
		io.WriteString(w, `{"name":"done","status":"DONE"}`)
	}))
	t.Cleanup(srv.Close)
	o := offersOf([]Config{{
		Project: "p", Zone: "z", MachineType: "n4-highcpu-8", NamePrefix: "w",
		ClientOptions: []option.ClientOption{option.WithEndpoint(srv.URL), option.WithoutAuthentication()},
	}})[0]

	for _, lease := range []string{"kept", "never"} {
		if err := o.Release(t.Context(), lease); err != nil {
			t.Errorf("release %s: %v", lease, err)
		}
	}
	if made["w-kept"] {
		t.Error("the instance was not deleted")
	}
	if err := o.Release(t.Context(), "broken"); err == nil {
		t.Error("a refused delete counted as released")
	}

	ctx, cancel := context.WithCancel(t.Context())
	during = cancel
	inst, err := o.Create(ctx, "new", cloud.Access{User: "wings"})
	if err == nil || inst == nil {
		t.Fatalf("interrupted create returned %v, %v; want the instance and an error", inst, err)
	}
	if err := inst.Delete(t.Context()); err != nil || made["w-new"] {
		t.Errorf("delete after an interrupted create: %v, still there %v", err, made["w-new"])
	}
}
