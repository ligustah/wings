package wings

import (
	"errors"
	"flag"
	"testing"
)

type fakeProvider struct {
	name string
	err  error
}

func (p fakeProvider) Name() string        { return p.name }
func (p fakeProvider) Flags(*flag.FlagSet) {}
func (p fakeProvider) New() (Provisioner, error) {
	return &stubProvisioner{name: p.name}, p.err
}

func registerFake(t *testing.T, name string) {
	t.Helper()
	RegisterProvider(fakeProvider{name: name})
	t.Cleanup(func() {
		providerMu.Lock()
		delete(providers, name)
		providerMu.Unlock()
	})
}

func TestResolveProviderSingle(t *testing.T) {
	registerFake(t, "fakeone")
	prov, err := resolveProvider("fakeone", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, chained := prov.(*chain); chained {
		t.Error("a single provider must not be wrapped in a chain")
	}
}

func TestResolveProviderListBuildsChainInOrder(t *testing.T) {
	registerFake(t, "fakea")
	registerFake(t, "fakeb")

	prov, err := resolveProvider("fakea:3,fakeb", false)
	if err != nil {
		t.Fatal(err)
	}
	c, ok := prov.(*chain)
	if !ok {
		t.Fatalf("got %T, want *chain", prov)
	}
	if len(c.specs) != 2 {
		t.Fatalf("got %d specs, want 2", len(c.specs))
	}
	if c.specs[0].Cap != 3 {
		t.Errorf("first cap = %d, want 3", c.specs[0].Cap)
	}
	if got := c.specs[0].Provisioner.(*stubProvisioner).name; got != "fakea" {
		t.Errorf("first provider = %q, want fakea", got)
	}
	if c.specs[1].Cap != 0 {
		t.Errorf("second cap = %d, want 0 (uncapped)", c.specs[1].Cap)
	}
}

func TestResolveProviderRejectsBadCap(t *testing.T) {
	registerFake(t, "fakec")
	if _, err := resolveProvider("fakec:nope", false); err == nil {
		t.Error("want an error for a non-integer cap")
	}
}

func TestResolveProviderUnknownName(t *testing.T) {
	registerFake(t, "faked")
	if _, err := resolveProvider("faked,ghost", false); err == nil {
		t.Error("want an error naming the unknown provider")
	}
}

type flaggedProvider struct {
	fakeProvider
	project *string
	spot    *bool
}

func (p flaggedProvider) Flags(fs *flag.FlagSet) {
	fs.StringVar(p.project, "project", "", "")
	fs.BoolVar(p.spot, "spot", true, "")
}

func TestProviderFlagsAcceptHyphenSpelling(t *testing.T) {
	var project string
	var spot bool
	RegisterProvider(flaggedProvider{fakeProvider{name: "flagged"}, &project, &spot})
	t.Cleanup(func() {
		providerMu.Lock()
		delete(providers, "flagged")
		providerMu.Unlock()
	})
	for _, args := range [][]string{
		{"-flagged.project=p1", "-flagged.spot=false"},
		{"-flagged-project", "p1", "-flagged-spot=false"},
	} {
		project, spot = "", true
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		registerProviderFlags(fs)
		if err := fs.Parse(args); err != nil {
			t.Fatalf("parse %v: %v", args, err)
		}
		if project != "p1" || spot {
			t.Errorf("parse %v: project=%q spot=%v, want p1 and false", args, project, spot)
		}
	}
}

type combiningProvisioner struct {
	stubProvisioner
	got []Provisioner
	mix bool
}

func (c *combiningProvisioner) Combine(others []Provisioner, mix bool) (Provisioner, error) {
	c.got, c.mix = others, mix
	return c, nil
}

type combiningProvider struct{ prov *combiningProvisioner }

func (p combiningProvider) Name() string              { return "fakeacombine" }
func (p combiningProvider) Flags(*flag.FlagSet)       {}
func (p combiningProvider) New() (Provisioner, error) { return p.prov, nil }

// THE POINT: -provider auto takes every provider its flags configure, leaving
// out the rest, and joins them through the first's Combiner, mixed as asked.
func TestAutoCombinesTheConfiguredProviders(t *testing.T) {
	first := &combiningProvisioner{}
	RegisterProvider(combiningProvider{prov: first})
	registerFake(t, "fakebconfigured")
	RegisterProvider(fakeProvider{name: "fakecunset", err: errors.New("-fakecunset.region is required")})
	t.Cleanup(func() {
		providerMu.Lock()
		delete(providers, "fakeacombine")
		delete(providers, "fakecunset")
		providerMu.Unlock()
	})

	prov, err := resolveProvider("auto", true)
	if err != nil {
		t.Fatal(err)
	}
	if prov != first || len(first.got) != 1 || first.got[0].(*stubProvisioner).name != "fakebconfigured" || !first.mix {
		t.Errorf("combined %v mix %v, want the configured other, mixed", first.got, first.mix)
	}
	if !mixClouds("auto", false) || mixClouds("auto", true) || !mixClouds("on", true) || mixClouds("off", false) {
		t.Error("-mix auto should mix unless -p2p; on and off should force it")
	}
}
