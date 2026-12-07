package cloud

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	// world, when set, is every machine running, as lease to "zone/type"; Find
	// then sees only those in the offer's zone, and counts its lookups in finds.
	world map[string]string
	finds *atomic.Int32

	creates    atomic.Int32
	mu         sync.Mutex
	released   []string
	releaseErr error
	deleted    []string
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
	if o.world == nil {
		return &fakeInstance{name: "vm-" + lease, o: o}, nil
	}
	o.finds.Add(1)
	zone, typ, _ := strings.Cut(o.world[lease], "/")
	if zone != o.zone {
		return nil, errors.New("not found")
	}
	return &fakeInstance{name: "vm-" + lease, o: o, typ: typ}, nil
}

func (o *fakeOffer) Release(_ context.Context, lease string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.released = append(o.released, lease)
	return o.releaseErr
}

func (o *fakeOffer) Refusal(error) time.Duration { return o.refusal }
func (o *fakeOffer) PreemptionCheck() string     { return o.check }

type fakeInstance struct {
	name, typ string
	o         *fakeOffer
}

func (i *fakeInstance) Name() string                        { return i.name }
func (i *fakeInstance) Type() string                        { return i.typ }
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

// settle has every ungated offer's price read, or read again once expire has
// run it out, and waits for the reads.
func settle(f *Fleet) {
	for _, e := range f.entries {
		if e.o.(*fakeOffer).priceGate == nil {
			e.refreshPrice(context.Background())
		}
	}
	for _, e := range f.entries {
		for e.o.(*fakeOffer).priceGate == nil && (!e.priced.Load() || e.lookingNow()) {
			time.Sleep(time.Millisecond)
		}
	}
}

func (e *entry) lookingNow() bool {
	e.priceMu.Lock()
	defer e.priceMu.Unlock()
	return e.looking
}

func expire(f *Fleet) {
	for _, e := range f.entries {
		e.priceMu.Lock()
		e.checked = time.Now().Add(-48 * time.Hour)
		e.priceMu.Unlock()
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
	f.SizeJobs(func(m wings.MachineSize) int { return max(1, m.CPUs/3) })
	if got := names(f.order()); got != "e2-standard-2 t2d-standard-4 n2-standard-8" {
		t.Fatalf("three vCPUs a job, order %s", got)
	}
	// By cores: one job a core makes the 8-vCPU type four jobs at $0.10.
	f.SizeJobs(func(m wings.MachineSize) int { return m.Cores })
	if got := names(f.order()); got != "t2d-standard-4 n2-standard-8 e2-standard-2" {
		t.Fatalf("a job a core, order %s", got)
	}

	// By memory: 9 GiB a job fits none on the 2-vCPU type's 8 GiB, which is
	// dropped, one on the 4-vCPU type's 16 ($0.16), three on the 8-vCPU type's
	// 32 ($0.133).
	for _, o := range []*fakeOffer{big, cheap, small} {
		o.price.MemoryGB = float64(4 * o.price.CPUs)
	}
	settle(f)
	expire(f)
	settle(f)
	f.SizeJobs(func(m wings.MachineSize) int { return int(m.MemoryGB / 9) })
	if got := names(f.order()); got != "n2-standard-8 t2d-standard-4" {
		t.Fatalf("9 GiB a job, order %s", got)
	}

	unknown := priced("c3-standard-4", 0, 0)
	f = fleet(t, quiet, unknown, big, cheap)
	settle(f)
	if got := names(f.order()); got != "t2d-standard-4 n2-standard-8 c3-standard-4" {
		t.Fatalf("with a price not found, order %s; want it last", got)
	}

	gated := priced("c3-standard-8", 0.01, 8)
	gated.priceGate = make(chan struct{})
	f = fleet(t, quiet, big, gated, cheap)
	settle(f)
	gated.refreshGate(f)
	if got := names(f.order()); got != "n2-standard-8 c3-standard-8 t2d-standard-4" {
		t.Fatalf("with a lookup still out, order %s; want as given", got)
	}
	close(gated.priceGate)
}

// refreshGate starts o's gated lookup, which settle leaves alone.
func (o *fakeOffer) refreshGate(f *Fleet) {
	for _, e := range f.entries {
		if e.o == o {
			e.refreshPrice(context.Background())
		}
	}
}

// THE POINT: a machine whose memory holds no job is never launched, nor
// benchmarked, and the price log keeps to the cheapest offers.
func TestAMachineTooSmallForAJobIsDropped(t *testing.T) {
	small, roomy := priced("small", 0.01, 8), priced("roomy", 0.10, 8)
	small.price.MemoryGB, roomy.price.MemoryGB = 8, 64
	var buf bytes.Buffer
	f := fleet(t, slog.New(slog.NewTextHandler(&buf, nil)), small, roomy)
	f.SizeJobs(func(m wings.MachineSize) int { return int(m.MemoryGB / 16) })
	settle(f)
	if got := names(f.order()); got != "roomy" {
		t.Errorf("order %s, want only roomy", got)
	}
	if kinds := f.Kinds(); len(kinds) != 1 || kinds[0].Name != "roomy" {
		t.Errorf("kinds %+v, want only roomy", kinds)
	}
	if strings.Contains(buf.String(), "type=small") {
		t.Errorf("logged a price for a machine that holds no job:\n%s", buf.String())
	}

	var many []*fakeOffer
	for i := range pricesLogged + 3 {
		many = append(many, priced(fmt.Sprintf("t%d", i), 0.01*float64(i+1), 4))
	}
	var log bytes.Buffer
	f = fleet(t, slog.New(slog.NewTextHandler(&log, nil)), many...)
	f.SizeJobs(func(m wings.MachineSize) int { return m.CPUs })
	settle(f)
	if n := strings.Count(log.String(), "wings: machine price"); n != pricesLogged {
		t.Errorf("%d prices logged, want the cheapest %d", n, pricesLogged)
	}
	if !strings.Contains(log.String(), "offers=3") {
		t.Errorf("the rest not counted:\n%s", log.String())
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
	f.SizeJobs(func(m wings.MachineSize) int { return m.CPUs / 2 })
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
// benchmarks cover every type a run tries first the one -prefer asks for: least
// measured time at today's price, the fastest, or the cheapest per job whatever
// was measured. A type they do not cover leaves the price order alone.
func TestMachineTypesAreKindsRankedByBenchmarks(t *testing.T) {
	inZone := func(o *fakeOffer, z string) *fakeOffer { o.zone = z; return o }
	c3d := inZone(priced("c3d-highcpu-8", 0.0969, 8), "b")
	f := fleet(t, quiet,
		inZone(priced("c2d-highcpu-8", 0.0483, 8), "b"),
		c3d,
		inZone(priced("c2d-highcpu-8", 0.0483, 8), "c"))
	settle(f)
	kinds := f.Kinds()
	if len(kinds) != 2 || kinds[0].Name != "c2d-highcpu-8" || kinds[1].Name != "c3d-highcpu-8" ||
		len(kinds[0].Provisioner.(*Fleet).entries) != 2 {
		t.Fatalf("kinds %+v, want c2d (two zones) then c3d", kinds)
	}

	measured := map[string]time.Duration{"c2d-highcpu-8": 4 * time.Second, "c3d-highcpu-8": 1500 * time.Millisecond}
	perOp := func(kind string) (time.Duration, bool) { v, ok := measured[kind]; return v, ok }
	const c3dFirst, c2dFirst = "c3d-highcpu-8 c2d-highcpu-8 c2d-highcpu-8", "c2d-highcpu-8 c2d-highcpu-8 c3d-highcpu-8"
	for _, tc := range []struct {
		prefer wings.Preference
		want   string
	}{
		{wings.PreferValue, c3dFirst}, // 0.0969×1.5 < 0.0483×4
		{wings.PreferFastest, c3dFirst},
		{wings.PreferCheapest, c2dFirst},
	} {
		f.RankBy(wings.Ranking{Prefer: tc.prefer, PerOp: perOp})
		if got := names(f.order()); got != tc.want {
			t.Errorf("prefer %s: order %s, want %s", tc.prefer, got, tc.want)
		}
	}

	f.RankBy(wings.Ranking{Prefer: wings.PreferValue, PerOp: perOp})
	c3d.price.PerHour = 0.2 // 0.2×1.5 > 0.0483×4
	expire(f)
	settle(f)
	if got := names(f.order()); got != c2dFirst {
		t.Errorf("after c3d's price rose, order %s; want c2d first", got)
	}

	delete(measured, "c2d-highcpu-8")
	if got := names(f.order()); got != c2dFirst {
		t.Errorf("with c2d unmeasured, order %s; want the price order", got)
	}
}

// THE POINT: a price is read again once it has run out, so new machines go to
// what is cheapest now; a failed read keeps the last price rather than
// forgetting it.
func TestPricesAreReadAgainWhenTheyRunOut(t *testing.T) {
	a, b := priced("a", 0.10, 4), priced("b", 0.12, 4)
	a.price.ValidFor = time.Hour
	f := fleet(t, quiet, a, b)
	settle(f)
	if got := names(f.order()); got != "a b" {
		t.Fatalf("order %s, want a first", got)
	}

	a.price.PerHour = 0.20
	settle(f)
	if got := names(f.order()); got != "a b" {
		t.Errorf("order %s before a's price ran out; want the price it was read at", got)
	}

	expire(f)
	settle(f)
	if got := names(f.order()); got != "b a" {
		t.Errorf("order %s after a's price ran out and rose; want b first", got)
	}

	b.priceErr = errors.New("pricing API down")
	expire(f)
	settle(f)
	if got := f.entries[1].price().PerHour; got != 0.12 {
		t.Errorf("b's price after a failed read %v, want the last, 0.12", got)
	}
}

// THE POINT: an offer whose zone does not sell its type is never tried and is no
// kind to benchmark, and a fleet with nothing sold says so rather than trying.
func TestAnOfferNotSoldIsDropped(t *testing.T) {
	gone := priced("gone", 0.01, 4)
	gone.priceErr = fmt.Errorf("machine type gone: %w", ErrNotOffered)
	f := fleet(t, quiet, gone, priced("kept", 0.10, 4))
	settle(f)
	if got := names(f.order()); got != "kept" {
		t.Errorf("order %s, want only kept", got)
	}
	if kinds := f.Kinds(); len(kinds) != 1 || kinds[0].Name != "kept" {
		t.Errorf("kinds %+v, want only kept", kinds)
	}

	only := fleet(t, quiet, gone)
	settle(only)
	if _, err := only.Provision(context.Background(), []string{"l1"}); err == nil || !strings.Contains(err.Error(), "gone") {
		t.Errorf("provision with nothing sold: %v, want an error naming the type", err)
	}
	if gone.creates.Load() != 0 {
		t.Error("an offer not sold was asked to create a machine")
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

// THE POINT: a machine a previous coordinator made is looked up once in each
// zone, not once per offer there, and goes to the offer of its own type rather
// than to whichever offer in its zone asked first.
func TestAMachineFoundAgainGoesToTheOfferOfItsType(t *testing.T) {
	world := map[string]string{"kept": "z/big"}
	finds := &atomic.Int32{}
	small := &fakeOffer{typ: "small", zone: "z", world: world, finds: finds}
	big := &fakeOffer{typ: "big", zone: "z", world: world, finds: finds}
	elsewhere := &fakeOffer{typ: "small", zone: "y", world: world, finds: finds}
	f := fleet(t, slog.New(slog.DiscardHandler), small, big, elsewhere)

	got, err := f.Reattach(t.Context(), []string{"kept", "gone"})
	if err != nil {
		t.Fatalf("Reattach: %v", err)
	}
	if len(got) != 1 || got[0].ID() != "kept" {
		t.Fatalf("found %v, want the one machine still running", got)
	}
	if owner := got[0].(*machine).e.o; owner != big {
		t.Fatalf("the big machine went to the %s offer", owner.Type())
	}
	if n := finds.Load(); n != 4 {
		t.Fatalf("%d lookups for 2 leases in 2 zones, want 4", n)
	}
}

// THE POINT: releasing leases asks each zone once, and a zone that cannot answer
// is an error, since the machine may be there.
func TestReleaseAsksEveryZone(t *testing.T) {
	small, big := &fakeOffer{typ: "small", zone: "z"}, &fakeOffer{typ: "big", zone: "z"}
	elsewhere := &fakeOffer{typ: "small", zone: "y"}
	f := fleet(t, quiet, small, big, elsewhere)
	if err := f.Release(t.Context(), []string{"a", "b"}); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if len(small.released) != 2 || len(big.released) != 0 || len(elsewhere.released) != 2 {
		t.Errorf("released %v, %v and %v; want both leases once per zone", small.released, big.released, elsewhere.released)
	}
	elsewhere.releaseErr = errors.New("no answer")
	if err := f.Release(t.Context(), []string{"a"}); err == nil {
		t.Error("a zone did not answer, yet the lease was called released")
	}
}
