package wings

import (
	"net/http"
	"slices"
	"time"
)

// bootingMachine is a machine asked for whose worker is not up yet.
type bootingMachine struct {
	// Lease names the machine, once one is minted for it.
	Lease string `json:"lease,omitempty"`
	// Type is its machine type, once the provider has supplied it.
	Type  string    `json:"type,omitempty"`
	Phase string    `json:"phase"`
	Since time.Time `json:"since"`
}

// Phases of a booting machine.
const (
	bootProvisioning = "provisioning" // asked of the provider
	bootStarting     = "starting"     // supplied; its worker is being installed and connected
)

// beginBoot records n machines about to be asked for, until endBoot.
func (c *Cluster) beginBoot(n int) []*bootingMachine {
	now := time.Now()
	b := make([]*bootingMachine, n)
	for i := range b {
		b[i] = &bootingMachine{Phase: bootProvisioning, Since: now}
	}
	c.mu.Lock()
	c.booting = append(c.booting, b...)
	c.mu.Unlock()
	return b
}

// endBoot forgets machines that came up or will not.
func (c *Cluster) endBoot(b []*bootingMachine) {
	c.mu.Lock()
	c.booting = slices.DeleteFunc(c.booting, func(m *bootingMachine) bool { return slices.Contains(b, m) })
	c.mu.Unlock()
}

// bootLeased names each booting machine by its lease.
func (c *Cluster) bootLeased(b []*bootingMachine, leases []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, m := range b {
		if i < len(leases) {
			m.Lease = leases[i]
		}
	}
}

// bootSupplied moves the machines the provider supplied on to starting and
// forgets the rest, which it did not.
func (c *Cluster) bootSupplied(b []*bootingMachine, machines []Machine) {
	got := map[string]Machine{}
	for _, m := range machines {
		got[m.ID()] = m
	}
	var gone []*bootingMachine
	c.mu.Lock()
	for _, bm := range b {
		m, ok := got[bm.Lease]
		if !ok {
			gone = append(gone, bm)
			continue
		}
		bm.Phase = bootStarting
		if t, ok := m.(interface{ Type() string }); ok {
			bm.Type = t.Type()
		}
	}
	c.mu.Unlock()
	c.endBoot(gone)
}

func (c *Cluster) handleBooting(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	out := make([]bootingMachine, 0, len(c.booting))
	for _, m := range c.booting {
		out = append(out, *m)
	}
	c.mu.Unlock()
	writeJSON(w, out)
}
