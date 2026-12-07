package azure

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	azcloud "github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud"
	azfake "github.com/Azure/azure-sdk-for-go/sdk/azcore/fake"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/ligustah/wings/cloud"
)

// fakeAzure answers ARM and the retail price list from one TLS server, and
// records the writes it was sent.
type fakeAzure struct {
	t      *testing.T
	srv    *httptest.Server
	skus   string
	prices string
	vmCode string // an ARM error code the VM create fails with

	mu     sync.Mutex
	puts   map[string]int
	bodies map[string]string
	gone   map[string]bool
}

func newFakeAzure(t *testing.T) *fakeAzure {
	f := &fakeAzure{t: t, puts: map[string]int{}, bodies: map[string]string{}, gone: map[string]bool{}}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	retailPrices = f.srv.URL + "/api/retail/prices"
	t.Cleanup(func() { retailPrices = "https://prices.azure.com/api/retail/prices" })
	return f
}

func (f *fakeAzure) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	path := r.URL.Path
	kind, name := "", path[strings.LastIndex(path, "/")+1:]
	for _, k := range []string{"networkSecurityGroups", "virtualNetworks", "publicIPAddresses", "networkInterfaces", "virtualMachines"} {
		if strings.Contains(path, "/"+k+"/") {
			kind = k
		}
	}
	switch {
	case strings.HasPrefix(path, "/api/retail/prices"):
		io.WriteString(w, f.prices)
	case strings.HasSuffix(path, "/providers/Microsoft.Compute/skus"):
		io.WriteString(w, `{"value":[`+f.skus+`]}`)
	case r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.puts[kind]++
		f.bodies[kind] = string(body)
		f.mu.Unlock()
		if kind == "virtualMachines" && f.vmCode != "" {
			w.WriteHeader(http.StatusConflict)
			io.WriteString(w, `{"error":{"code":"`+f.vmCode+`","message":"no"}}`)
			return
		}
		props := `"provisioningState":"Succeeded"`
		switch kind {
		case "virtualNetworks":
			props += `,"subnets":[{"id":"` + path + `/subnets/workers"}]`
		case "publicIPAddresses":
			props += `,"ipAddress":"203.0.113.7"`
		}
		io.WriteString(w, `{"id":"`+path+`","properties":{`+props+`}}`)
	case r.Method == http.MethodDelete:
		f.mu.Lock()
		f.gone[kind+"/"+name] = true
		f.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/runCommand"):
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.bodies["runCommand"] = string(body)
		f.mu.Unlock()
		io.WriteString(w, `{"value":[]}`)
	case r.Method == http.MethodGet && kind == "publicIPAddresses":
		io.WriteString(w, `{"id":"`+path+`","properties":{"ipAddress":"203.0.113.8"}}`)
	case strings.HasSuffix(path, "/instanceView"):
		f.mu.Lock()
		gone := f.gone["virtualMachines/"+strings.TrimSuffix(path[strings.Index(path, "/virtualMachines/")+len("/virtualMachines/"):], "/instanceView")]
		f.mu.Unlock()
		if gone {
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error":{"code":"ResourceNotFound","message":"gone"}}`)
			return
		}
		io.WriteString(w, `{"statuses":[{"code":"ProvisioningState/succeeded"},{"code":"PowerState/running"}]}`)
	default:
		f.t.Errorf("unexpected %s %s", r.Method, path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeAzure) config(size string, spot bool) Config {
	return Config{
		SubscriptionID: "sub", ResourceGroup: "rg", Location: "swedencentral", Zone: "2", VMSize: size, Spot: spot,
		Credential: &azfake.TokenCredential{},
		ClientOptions: &arm.ClientOptions{ClientOptions: azcore.ClientOptions{
			Cloud: azcloud.Configuration{
				ActiveDirectoryAuthorityHost: f.srv.URL,
				Services: map[azcloud.ServiceName]azcloud.ServiceConfiguration{
					azcloud.ResourceManager: {Endpoint: f.srv.URL, Audience: "https://management.azure.com"},
				},
			},
			Transport: f.srv.Client(),
			Retry:     policy.RetryOptions{MaxRetries: -1},
		}},
	}
}

const cobalt = `{"resourceType":"virtualMachines","name":"Standard_D8pls_v6","locationInfo":[{"location":"swedencentral","zones":["1","2","3"]}],` +
	`"capabilities":[{"name":"vCPUs","value":"8"},{"name":"MemoryGB","value":"16"},{"name":"vCPUsPerCore","value":"1"}]}`
const zen = `{"resourceType":"virtualMachines","name":"Standard_D8as_v6","locationInfo":[{"location":"swedencentral","zones":["1","2","3"]}],` +
	`"restrictions":[{"type":"Zone","reasonCode":"NotAvailableForSubscription","restrictionInfo":{"zones":["2"]}}],` +
	`"capabilities":[{"name":"vCPUs","value":"8"},{"name":"MemoryGB","value":"32"},{"name":"vCPUsPerCore","value":"2"}]}`

func items(it ...string) string {
	return `{"Items":[` + strings.Join(it, ",") + `],"NextPageLink":null}`
}

func item(sku, product string, price float64, from string) string {
	b, _ := json.Marshal(map[string]any{
		"retailPrice": price, "skuName": sku, "productName": product, "type": "Consumption",
		"unitOfMeasure": "1 Hour", "effectiveStartDate": from,
	})
	return string(b)
}

// THE POINT: an offer is priced at the Linux Spot or pay-as-you-go price that
// took effect last, sized from the subscription's SKU list, cores counted from
// vCPUs per core; a size the zone or subscription lacks is not offered.
func TestOffersArePricedFromTheSKUsAndThePriceList(t *testing.T) {
	f := newFakeAzure(t)
	f.skus = cobalt + "," + zen
	f.prices = items(
		item("D8pls v6 Spot", "Virtual Machines Dplsv6 Series", 0.053848, "2026-11-01T00:00:00Z"),
		item("D8pls v6 Spot", "Virtual Machines Dplsv6 Series", 0.048972, "2026-12-01T00:00:00Z"),
		item("D8pls v6 Spot", "Virtual Machines Dplsv6 Series", 0.01, "2099-01-01T00:00:00Z"),
		item("D8pls v6 Spot", "Virtual Machines Dplsv6 Series Windows", 0.2, "2026-12-01T00:00:00Z"),
		item("D8pls v6 Low Priority", "Virtual Machines Dplsv6 Series", 0.03, "2026-12-01T00:00:00Z"),
		item("D8pls v6", "Virtual Machines Dplsv6 Series", 0.265, "2024-10-01T00:00:00Z"),
	)
	spot := offersOf([]Config{f.config("Standard_D8pls_v6", true)})[0]
	p, err := spot.Price(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if p != (cloud.Price{PerHour: 0.048972, CPUs: 8, Cores: 8, MemoryGB: 16, Spot: true, ValidFor: priceValidity}) {
		t.Errorf("spot price %+v, want this month's $0.048972, 8 vCPUs on 8 cores, 16 GiB", p)
	}
	payg := offersOf([]Config{f.config("Standard_D8pls_v6", false)})[0]
	if p, err = payg.Price(t.Context()); err != nil || p.PerHour != 0.265 {
		t.Errorf("pay-as-you-go price %+v %v, want $0.265", p, err)
	}

	for _, size := range []string{"Standard_D8as_v6", "Standard_Q8_v9"} {
		if _, err := offersOf([]Config{f.config(size, true)})[0].Price(t.Context()); !errors.Is(err, cloud.ErrNotOffered) {
			t.Errorf("%s: %v, want not offered", size, err)
		}
	}
	f.prices = items()
	if _, err := offersOf([]Config{f.config("Standard_D8pls_v6", true)})[0].Price(t.Context()); !errors.Is(err, cloud.ErrNotOffered) {
		t.Errorf("no price listed: %v, want not offered", err)
	}
}

// THE POINT: a VM is made in the shared network, once made, with its own IP
// and interface; as Spot it is deleted on eviction; the run's key is its
// login's; and deleting it takes its interface and IP too.
func TestAVMIsMadeAndDeletedWithWhatItUses(t *testing.T) {
	f := newFakeAzure(t)
	o := offersOf([]Config{f.config("Standard_D8pls_v6", true)})[0]
	acc := cloud.Access{User: "wings", AuthorizedKey: "ssh-ed25519 AAAA run"}
	var made []cloud.Instance
	for _, lease := range []string{"l1", "l2"} {
		inst, err := o.Create(t.Context(), lease, acc)
		if err != nil {
			t.Fatalf("create %s: %v", lease, err)
		}
		made = append(made, inst)
	}
	if made[0].Name() != "wings-l1" || made[0].Addr() != "203.0.113.7" {
		t.Errorf("made %s at %s", made[0].Name(), made[0].Addr())
	}
	if f.puts["virtualNetworks"] != 1 || f.puts["networkSecurityGroups"] != 1 || f.puts["virtualMachines"] != 2 {
		t.Errorf("puts %v, want the network once and two VMs", f.puts)
	}
	vm := f.bodies["virtualMachines"]
	for _, want := range []string{`"priority":"Spot"`, `"evictionPolicy":"Delete"`, `"keyData":"ssh-ed25519 AAAA run"`,
		`"adminUsername":"wings"`, `"zones":["2"]`, `"sku":"12-arm64"`, `"deleteOption":"Delete"`} {
		if !strings.Contains(vm, want) {
			t.Errorf("VM body lacks %s:\n%s", want, vm)
		}
	}
	if alive, err := made[0].Alive(t.Context()); err != nil || !alive {
		t.Errorf("alive %v %v, want running", alive, err)
	}
	if err := made[0].Delete(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"virtualMachines/wings-l1", "networkInterfaces/wings-l1-nic", "publicIPAddresses/wings-l1-ip"} {
		if !f.gone[k] {
			t.Errorf("%s not deleted; deleted %v", k, f.gone)
		}
	}
	if err := o.Release(t.Context(), "l2"); err != nil {
		t.Fatal(err)
	}
	if !f.gone["virtualMachines/wings-l2"] {
		t.Error("releasing l2 did not delete its VM")
	}
	if alive, err := made[0].Alive(t.Context()); err != nil || alive {
		t.Errorf("after delete alive %v %v, want gone", alive, err)
	}

	f.vmCode = "ZonalAllocationFailed"
	_, err := o.Create(t.Context(), "l3", acc)
	if err == nil || o.Refusal(err) != refusedFor {
		t.Errorf("an allocation failure: %v, refused for %v; want passed over for %v", err, o.Refusal(err), refusedFor)
	}
	f.vmCode = "SkuNotAvailable"
	if _, err := o.Create(t.Context(), "l4", acc); o.Refusal(err) != cloud.Forever {
		t.Errorf("a size not available: refused for %v, want for good", o.Refusal(err))
	}
}

// THE POINT: a running VM of a lease is found again, at its IP, with the new
// run's key pushed onto it; one that is gone is not.
func TestAVMIsFoundAgainWithTheNewKey(t *testing.T) {
	f := newFakeAzure(t)
	o := offersOf([]Config{f.config("Standard_D8pls_v6", true)})[0]
	inst, err := o.Find(t.Context(), "l1", cloud.Access{User: "wings", AuthorizedKey: "ssh-ed25519 BBBB next"})
	if err != nil {
		t.Fatal(err)
	}
	if inst.Addr() != "203.0.113.8" {
		t.Errorf("found at %s", inst.Addr())
	}
	if cmd := f.bodies["runCommand"]; !strings.Contains(cmd, "ssh-ed25519 BBBB next") || !strings.Contains(cmd, "/home/wings/.ssh/authorized_keys") {
		t.Errorf("run command %s, want the key appended to the login's keys", cmd)
	}
	f.gone["virtualMachines/wings-l2"] = true
	if _, err := o.Find(t.Context(), "l2", cloud.Access{User: "wings"}); err == nil {
		t.Error("a VM that is gone was found")
	}
}

// THE POINT: sizes with a "p" among their feature letters run Arm workers.
func TestArmSizesAreTold(t *testing.T) {
	for size, want := range map[string]string{
		"Standard_D8pls_v6": "linux/arm64", "Standard_E16ps_v5": "linux/arm64", "Standard_B2pls_v2": "linux/arm64",
		"Standard_D8as_v6": "linux/amd64", "Standard_F8s_v2": "linux/amd64", "Standard_D8ds_v6": "linux/amd64",
	} {
		if got := platformOf(size); got != want {
			t.Errorf("%s: %s, want %s", size, got, want)
		}
	}
}
