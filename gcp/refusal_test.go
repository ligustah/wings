package gcp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ligustah/wings/cloud"
	"google.golang.org/api/option"
)

// fakeCompute answers every instance insert with refuse.
func fakeCompute(t *testing.T, refuse func(w http.ResponseWriter, r *http.Request)) *offer {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/instances"):
			refuse(w, r)
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/operations/quota"):
			io.WriteString(w, `{"name":"quota","status":"DONE","httpErrorStatusCode":403,"httpErrorMessage":"FORBIDDEN",`+
				`"error":{"errors":[{"code":"QUOTA_EXCEEDED","message":"Quota 'CPUS_PER_VM_FAMILY' exceeded."}]}}`)
		default:
			io.WriteString(w, `{"name":"done","status":"DONE"}`)
		}
	}))
	t.Cleanup(srv.Close)
	return offersOf([]Config{{
		Project: "p", Zone: "z", MachineType: "c3d-highcpu-8",
		ClientOptions: []option.ClientOption{option.WithEndpoint(srv.URL), option.WithoutAuthentication()},
	}})[0].(*offer)
}

// THE POINT: a zone that does not offer the machine type is not asked again,
// and one out of quota is passed over for a while, since quota frees as
// machines are released; anything else says nothing about the zone.
func TestCreateFailuresAreReadAsRefusals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		refuse func(w http.ResponseWriter, r *http.Request)
		want   int64
	}{
		{"machine type not in the zone", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":{"code":400,"message":"Invalid value for field 'resource.machineType': `+
				`'zones/z/machineTypes/c3d-highcpu-8'. Machine type with name 'c3d-highcpu-8' does not exist in zone 'z'.",`+
				`"errors":[{"reason":"invalid","message":"does not exist"}]}}`)
		}, int64(cloud.Forever)},
		{"out of quota", func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, `{"name":"quota","status":"RUNNING"}`)
		}, int64(refusedFor)},
		{"server error", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			io.WriteString(w, `{"error":{"code":500,"message":"backend error"}}`)
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := fakeCompute(t, tc.refuse)
			inst, err := o.Create(t.Context(), "a", cloud.Access{User: "wings", AuthorizedKey: "ssh-ed25519 AAAA wings"})
			if err == nil {
				t.Fatal("Create succeeded")
			}
			if inst == nil {
				t.Fatal("a failed Create returned nothing to delete")
			}
			if got := int64(o.Refusal(err)); got != tc.want {
				t.Fatalf("Refusal(%v) = %v, want %v", err, got, tc.want)
			}
		})
	}
}
