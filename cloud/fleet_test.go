package cloud

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ligustah/wings"
)

// fakeOffer is an offer whose cloud is a few fields.
type fakeOffer struct {
	typ, zone, platform string
	price               Price
	priceErr            error
	priceGate           chan struct{}
	createErr           error
	refusal             time.Duration
	check               string

	creates atomic.Int32
	mu      sync.Mutex
	deleted []string
}

func (o *fakeOffer) Type() string { return o.typ }
func (o *fakeOffer) Zone() string { return o.zone }
func (o *fakeOffer) Platform() string {
	if o.platform == "" {
		return "linux/amd64"
	}
	return o.platform
}

func (o *fakeOffer) Price(ctx context.Context) (Price, error) {
	if o.priceGate != nil {
		select {
		case <-o.priceGate:
		case <-ctx.Done():
			return Price{}, ctx.Err()
		}
	}
	return o.price, o.priceErr
}

func (o *fakeOffer) Create(_ context.Context, lease string, _ Access) (Instance, error) {
	o.creates.Add(1)
	inst := &fakeInstance{name: "vm-" + lease, o: o}
	return inst, o.createErr
}

func (o *fakeOffer) Find(_ context.Context, lease string, _ Access) (Instance, error) {
	return &fakeInstance{name: "vm-" + lease, o: o}, nil
}

func (o *fakeOffer) Refusal(error) time.Duration { return o.refusal }
func (o *fakeOffer) PreemptionCheck() string     { return o.check }

type fakeInstance struct {
	name string
	o    *fakeOffer
}

func (i *fakeInstance) Name() string                        { return i.name }
func (i *fakeInstance) Addr() string                        { return "192.0.2.1" }
func (i *fakeInstance) Alive(context.Context) (bool, error) { return true, nil }
func (i *fakeInstance) Delete(context.Context) error {
	i.o.mu.Lock()
	defer i.o.mu.Unlock()
	i.o.deleted = append(i.o.deleted, i.name)
	return nil
}

type fakeConn struct{ env map[string]string }

func (c *fakeConn) Upload(context.Context, io.Reader, int64, string) error { return nil }
func (c *fakeConn) Run(context.Context, string) (string, error)            { return "", nil }
func (c *fakeConn) Start(_ context.Context, _ string, env map[string]string, _ string) error {
	c.env = env
	return nil
}
func (c *fakeConn) Forward(context.Context, int) (string, error) { return "127.0.0.1:1", nil }
func (c *fakeConn) Close() error                                 { return nil }

func priced(typ string, perHour float64, cpus int) *fakeOffer {
	return &fakeOffer{typ: typ, zone: "z", price: Price{PerHour: perHour, CPUs: cpus, Cores: cpus / 2}}
}

// fleet makes a Fleet over offers whose prices are already looked up, dialing
// nothing.
func fleet(t *testing.T, log *slog.Logger, offers ...*fakeOffer) *Fleet {
	t.Helper()
	os := make([]Offer, len(offers))
	for i, o := range offers {
		os[i] = o
	}
	f := New(os, Options{Logger: log}).(*Fleet)
	f.s.dial = func(context.Context, string, Access, sshSigner, Options) (conn, error) { return &fakeConn{}, nil }
	return f
}

func settle(f *Fleet) {
	for _, e := range f.entries {
		if e.o.(*fakeOffer).priceGate == nil {
			e.lookUpPrice(context.Background())
		}
	}
	for _, e := range f.entries {
		for e.o.(*fakeOffer).priceGate == nil && !e.priced.Load() {
			time.Sleep(time.Millisecond)
		}
	}
}

func names(es []*entry) string {
	var out []string
	for _, e := range es {
		out = append(out, e.o.Type())
	}
	return strings.Join(out, " ")
}

var quiet = slog.New(slog.DiscardHandler)

// THE POINT: machine types are launched cheapest per job first once every
// price is known, and in the order given until then.
func TestFallbacksLaunchTheCheapestPerJobFirst(t *testing.T) {
	big := priced("n2-standard-8", 0.40, 8)    // $0.050 a vCPU
	cheap := priced("t2d-standard-4", 0.16, 4) // $0.040 a vCPU
	small := priced("e2-standard-2", 0.10, 2)  // $0.050 a vCPU
	f := fleet(t, quiet, big, small, cheap)
	settle(f)
	if got := names(f.order()); got != "t2d-standard-4 n2-standard-8 e2-standard-2" {
		t.Fatalf("order %s", got)
	}

	// Three vCPUs a job: each type runs one job, the 8-vCPU type two, so the
	// 2-vCPU type is cheapest at $0.10 a job, then $0.16, then $0.20.
	f.SizeJobs(func(cpus, cores int) int { return cpus / 3 })
	if got := names(f.order()); got != "e2-standard-2 t2d-standard-4 n2-standard-8" {
		t.Fatalf("three vCPUs a job, order %s", got)
	}
	// By cores: one job a core makes the 8-vCPU type four jobs at $0.10.
	f.SizeJobs(func(cpus, cores int) int { return cores })
	if got := names(f.order()); got != "t2d-standard-4 n2-standard-8 e2-standard-2" {
		t.Fatalf("a job a core, order %s", got)
	}

	unknown := priced("c3-standard-4", 0, 0)
	f = fleet(t, quiet, big, unknown, cheap)
	settle(f)
	if got := names(f.order()); got != "n2-standard-8 c3-standard-4 t2d-standard-4" {
		t.Fatalf("with a price unknown, order %s; want as given", got)
	}
}

// THE POINT: offers' prices are logged together, per job and cheapest first,
// once every lookup is over and jobs are sized, in whichever order; one that
// found no price is left out.
func TestPricesAreLoggedPerJobCheapestFirst(t *testing.T) {
	var buf bytes.Buffer
	gate := make(chan struct{})
	last := priced("c3d-highcpu-16", 0.1939, 16)
	last.priceGate = gate
	f := fleet(t, slog.New(slog.NewTextHandler(&buf, nil)),
		priced("n2d-highcpu-8", 0.1647, 8),
		priced("c2d-highcpu-8", 0.0483, 8),
		&fakeOffer{typ: "e2-highcpu-8", priceErr: errors.New("not listed")},
		last)
	f.SizeJobs(func(cpus, cores int) int { return cpus / 2 })
	settle(f)
	if strings.Contains(buf.String(), "machine price") {
		t.Fatalf("logged before every lookup was over: %s", buf.String())
	}
	close(gate)
	for !f.entries[3].priced.Load() {
		time.Sleep(time.Millisecond)
	}
	f.s.logPrices()

	var order []string
	for line := range strings.Lines(buf.String()) {
		if !strings.Contains(line, "machine price") {
			continue
		}
		_, rest, _ := strings.Cut(line, "type=")
		order = append(order, strings.Fields(rest)[0])
	}
	if got := strings.Join(order, " "); got != "c2d-highcpu-8 c3d-highcpu-16 n2d-highcpu-8" {
		t.Fatalf("logged in order %q:\n%s", got, buf.String())
	}
	if !strings.Contains(buf.String(), "type=c2d-highcpu-8 zone=z spot=false usd_per_job_hour=0.0121 jobs=4 usd_per_hour=0.0483") {
		t.Fatalf("the c2d line is not per job:\n%s", buf.String())
	}
}

// THE POINT: the first machines wait for the price lookups, so they are the
// cheapest type rather than the first listed; a lookup that never answers holds
// them up only priceWait. Seen for real: a run's first VM a c3d at twice the
// c2d's price per job, its prices arriving 8s later.
func TestTheFirstProvisionWaitsForPrices(t *testing.T) {
	gate := make(chan struct{})
	listedFirst := priced("c3d-highcpu-8", 0.0969, 8)
	cheaper := priced("c2d-highcpu-8", 0.0483, 8)
	listedFirst.priceGate, cheaper.priceGate = gate, gate
	f := fleet(t, quiet, listedFirst, cheaper)
	go func() {
		time.Sleep(100 * time.Millisecond)
		close(gate)
	}()
	ms, err := f.Provision(t.Context(), []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	if cheaper.creates.Load() != 1 || listedFirst.creates.Load() != 0 || ms[0].(*machine).e.o != cheaper {
		t.Fatalf("created %d c2d and %d c3d; want the cheaper c2d", cheaper.creates.Load(), listedFirst.creates.Load())
	}

	old := priceWait
	priceWait = 100 * time.Millisecond
	t.Cleanup(func() { priceWait = old })
	never := priced("n2d-highcpu-8", 0, 0)
	never.priceGate = make(chan struct{})
	start := time.Now()
	if _, err := fleet(t, quiet, never).Provision(t.Context(), []string{"b"}); err != nil {
		t.Fatal(err)
	}
	if waited := time.Since(start); waited > 5*time.Second {
		t.Fatalf("waited %s on a lookup that never answers, want about priceWait", waited)
	}
}

// THE POINT: -bench sees one kind per machine type, its zones together, and once
// benchmarks price every type a run tries the cheapest by them first, whatever
// the vCPU prices say; a type they do not cover leaves the price order alone.
func TestMachineTypesAreKindsRankedByBenchmarks(t *testing.T) {
	inZone := func(o *fakeOffer, z string) *fakeOffer { o.zone = z; return o }
	f := fleet(t, quiet,
		inZone(priced("c2d-highcpu-8", 0.0483, 8), "b"),
		inZone(priced("c3d-highcpu-8", 0.0969, 8), "b"),
		inZone(priced("c2d-highcpu-8", 0.0483, 8), "c"))
	settle(f)
	kinds := f.Kinds()
	if len(kinds) != 2 || kinds[0].Name != "c2d-highcpu-8" || kinds[1].Name != "c3d-highcpu-8" ||
		len(kinds[0].Provisioner.(*Fleet).entries) != 2 {
		t.Fatalf("kinds %+v, want c2d (two zones) then c3d", kinds)
	}

	measured := map[string]float64{"c2d-highcpu-8": 0.004, "c3d-highcpu-8": 0.003}
	f.RankBy(func(kind string) (float64, bool) { v, ok := measured[kind]; return v, ok })
	if got := names(f.order()); got != "c3d-highcpu-8 c2d-highcpu-8 c2d-highcpu-8" {
		t.Errorf("order %s, want the type benchmarks found cheaper first", got)
	}
	delete(measured, "c2d-highcpu-8")
	if got := names(f.order()); got != "c2d-highcpu-8 c2d-highcpu-8 c3d-highcpu-8" {
		t.Errorf("with c2d unmeasured, order %s; want the price order", got)
	}
}

// THE POINT: an offer its cloud refused for good is not asked again, one out of
// capacity is passed over for the time its cloud's error implies and then asked
// again, and either way the machines spill to the next offer.
func TestARefusedOfferIsPassedOver(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal time.Duration
		askedAt time.Duration
		asked   int32
	}{
		{"for good", Forever, time.Hour, 1},
		{"for a while, still refused", time.Minute, 30 * time.Second, 1},
		{"for a while, then asked again", time.Minute, 2 * time.Minute, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refused := &fakeOffer{typ: "c4-highcpu-8", zone: "b", createErr: errors.New("no"), refusal: tc.refusal}
			next := &fakeOffer{typ: "c4-highcpu-8", zone: "c"}
			f := fleet(t, quiet, refused, next)
			settle(f)
			if ms, err := f.Provision(t.Context(), []string{"a"}); err != nil || len(ms) != 1 {
				t.Fatalf("Provision: %v, %d machines", err, len(ms))
			}
			if len(refused.deleted) != 1 {
				t.Fatalf("the failed create left %v deleted; want what it made deleted", refused.deleted)
			}
			e := f.entries[0]
			e.mu.Lock()
			if !e.refusedUntil.IsZero() {
				e.refusedUntil = e.refusedUntil.Add(-tc.askedAt)
			}
			e.mu.Unlock()
			if _, err := f.Provision(t.Context(), []string{"b"}); err != nil {
				t.Fatal(err)
			}
			if got := refused.creates.Load(); got != tc.asked {
				t.Fatalf("refused offer asked %d times, want %d", got, tc.asked)
			}
			if got := next.creates.Load(); got != 2 {
				t.Fatalf("next offer made %d machines, want both", got)
			}
		})
	}
}

// THE POINT: a machine's worker is told how to stop the machine and, where its
// cloud warns before taking it back, how to hear that; a machine reports its
// offer's price and platform.
func TestAMachineCarriesItsOffersFacts(t *testing.T) {
	o := priced("c4a-highcpu-8", 0.08, 8)
	o.platform, o.check = "linux/arm64", "curl -s metadata"
	f := fleet(t, quiet, o)
	settle(f)
	ms, err := f.Provision(t.Context(), []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	m := ms[0].(*machine)
	if err := m.Start(t.Context(), "worker", map[string]string{"WINGS_MODE": "worker"}); err != nil {
		t.Fatal(err)
	}
	env := m.ssh.(*fakeConn).env
	if env[wings.StopMachineEnv] != stopCommand || env[wings.PreemptionCheckEnv] != "curl -s metadata" || env["WINGS_MODE"] != "worker" {
		t.Fatalf("worker env %v", env)
	}
	if m.HourlyPrice() != 0.08 || m.Platform() != "linux/arm64" {
		t.Fatalf("price %v platform %s", m.HourlyPrice(), m.Platform())
	}
	if err := m.Close(t.Context()); err != nil || len(o.deleted) != 1 {
		t.Fatalf("Close: %v, deleted %v", err, o.deleted)
	}
}

// THE POINT: a machine type whose CPU no embedded worker runs on is never
// launched, and a binary that carries none launches any.
func TestMachineTypesWithoutAWorkerAreSkipped(t *testing.T) {
	offers := []Offer{
		&fakeOffer{typ: "c4a-standard-4", zone: "a", platform: "linux/arm64"},
		&fakeOffer{typ: "n4-standard-4", zone: "a"},
		&fakeOffer{typ: "c4a-standard-4", zone: "b", platform: "linux/arm64"},
		&fakeOffer{typ: "n4-standard-4", zone: "b"},
	}
	got, err := WithWorkers(offers, []string{"linux/amd64"}, quiet)
	if err != nil || len(got) != 2 || got[0].Type() != "n4-standard-4" || got[1].Type() != "n4-standard-4" {
		t.Fatalf("got %d offers, %v; want n4 in both zones", len(got), err)
	}
	if got, _ := WithWorkers(offers, []string{"linux/amd64", "linux/arm64"}, quiet); len(got) != 4 {
		t.Errorf("%d offers kept with both workers embedded, want all 4", len(got))
	}
	if got, _ := WithWorkers(offers, nil, quiet); len(got) != 4 {
		t.Errorf("%d offers kept with no worker embedded, want all 4", len(got))
	}
	if _, err := WithWorkers(offers[:1], []string{"linux/amd64"}, quiet); err == nil || !strings.Contains(err.Error(), "-worker") {
		t.Errorf("only Arm offers with an amd64 worker: %v, want a refusal naming -worker", err)
	}
}
