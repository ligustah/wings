package cloud

import (
	"errors"
	"testing"

	"github.com/ligustah/wings"
)

// THE POINT: mixed, fleets become one whose offers are ranked together, the
// cheapest of any cloud first; picked, the cloud with the cheapest offer is
// used alone, and the next only when it cannot supply.
func TestFleetsCombineMixedOrPicked(t *testing.T) {
	inCloud := func(typ string, perHour float64) *fakeOffer { return priced(typ, perHour, 4) }
	gcpDear, gcpCheap := inCloud("n4-highcpu-4", 0.20), inCloud("c4a-highcpu-4", 0.06)
	awsMid := inCloud("m7a.xlarge", 0.10)
	gcp, aws := fleet(t, quiet, gcpDear, gcpCheap), fleet(t, quiet, awsMid)

	mixed, err := aws.Combine([]wings.Provisioner{gcp}, true)
	if err != nil {
		t.Fatal(err)
	}
	m := mixed.(*Fleet)
	m.s.dial = gcp.s.dial
	settle(m)
	if got := names(m.order()); got != "c4a-highcpu-4 m7a.xlarge n4-highcpu-4" {
		t.Errorf("mixed order %s, want the cheapest of either cloud first", got)
	}

	p, err := aws.Combine([]wings.Provisioner{gcp}, false)
	if err != nil {
		t.Fatal(err)
	}
	settle(gcp)
	settle(aws)
	if _, err := p.Provision(t.Context(), []string{"l1"}); err != nil {
		t.Fatal(err)
	}
	if gcpCheap.creates.Load() != 1 || awsMid.creates.Load() != 0 {
		t.Errorf("picked: gcp made %d, aws %d; want the cloud with the cheapest offer", gcpCheap.creates.Load(), awsMid.creates.Load())
	}
	gcpCheap.createErr, gcpDear.createErr = errors.New("no"), errors.New("no")
	if _, err := p.Provision(t.Context(), []string{"l2"}); err != nil {
		t.Fatal(err)
	}
	if awsMid.creates.Load() != 1 {
		t.Error("picked: when the first cloud could not supply, the next was not asked")
	}

	if _, err := aws.Combine([]wings.Provisioner{&struct{ wings.Provisioner }{}}, true); err == nil {
		t.Error("a provisioner that is no fleet was combined")
	}
}
