package wings

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/joho/godotenv"

	"github.com/ligustah/wings/flow"
	"github.com/ligustah/wings/internal/payload"
)

// CoordinatorOptions is what a generated coordinator main hands to
// [CoordinatorMain]; `wings build` writes the code that constructs it.
type CoordinatorOptions struct {
	// Workers are the worker binaries embedded by the generated main, one per
	// platform; each machine gets the one for its own.
	Workers []WorkerBinary

	// Provisioner supplies machines for the remote target. Nil refuses
	// -target=remote unless a provider is linked in.
	Provisioner Provisioner
}

// WorkerBinary is a worker compiled for GOOS/GOARCH, gzip-compressed.
type WorkerBinary struct {
	GOOS, GOARCH string
	Gzip         []byte
}

// WorkerMain is the entire worker binary: a call to this plus an import of the
// package whose [flow.Define] calls register the work. It does not return.
func WorkerMain() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	log := slog.Default()

	if !isWorkerProcess() {
		fmt.Fprintf(os.Stderr,
			"This is the wings WORKER binary. It is uploaded and started by a coordinator,\n"+
				"which sets %s=%s. Run the coordinator binary instead.\n", envMode, modeWorker)
		os.Exit(2)
	}

	if err := runWorkerProcess(ctx, log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("wings: worker exiting", "err", err)
		os.Exit(1)
	}
}

// CoordinatorMain is the entire coordinator binary: it parses the standard
// flags, brings a cluster up, runs the chosen workflow, and takes it down again.
// It does not return.
func CoordinatorMain(opts CoordinatorOptions) {
	// A .env supplies HEADSCALE_URL and HEADSCALE_PRE_AUTH_KEY for the overlay; a
	// name already in the environment wins, and a missing file is fine.
	_ = godotenv.Load()

	for _, w := range opts.Workers {
		payload.Set(w.Gzip, w.GOOS, w.GOARCH)
	}

	var (
		target           = flag.String("target", "inprocess", "where workers run: inprocess | local | remote")
		provider         = flag.String("provider", "", providerUsage())
		mix              = flag.String("mix", "auto", "with -provider auto: on puts each machine on the best offer of any cloud; off picks the cheapest cloud and uses it alone until it cannot supply; auto mixes unless -p2p, whose nodes talk to each other too much to span clouds")
		workers          = flag.Int("workers", 0, "number of workers; 0 uses the default for the target")
		concurrency      = flag.Int("concurrency", 0, "jobs in flight per worker; 0 lets each worker decide by -cpus-per-job")
		cpusPerJob       = flag.Float64("cpus-per-job", 0, "when -concurrency is 0, CPUs of each worker's own machine per job in flight, so 2 on an 8-CPU machine runs 4 (rounded down, at least one per worker, fractions fine); 0 means 1, so a mixed fleet fills each machine by its size")
		coresPerJob      = flag.Float64("cores-per-job", 0, "like -cpus-per-job, counting physical cores rather than hardware threads, so 1 runs 4 jobs on an 8-vCPU machine with two threads a core and 8 on one without; it takes precedence over -cpus-per-job")
		memPerJob        = flag.Float64("mem-per-job", 0, "when -concurrency is 0, GiB of each worker's memory per job in flight, on top of the CPU share, so 6 on a 16 GiB machine runs 2; a call of an activity declaring more with flow.WithResources takes several slots; 0 leaves memory out")
		fillCPU          = flag.Bool("fill-cpu", false, "when -concurrency is 0, have each worker keep changing how many jobs it runs to keep about 110% of its CPUs' worth of work ready to run, starting from -cpus-per-job or -cores-per-job; -mem-per-job still caps it")
		dir              = flag.String("dir", "", "data directory; empty uses ./wings-data")
		localShared      = flag.Bool("local-shared-broker", false, "for -target local: workers share the coordinator's broker instead of each keeping its own data")
		ui               = flag.String("ui", "", "serve a read-only inspection UI and API at this address; a bare port or :PORT or 0.0.0.0:PORT binds every interface (reachable over e.g. Tailscale), 127.0.0.1:PORT stays local; empty is off")
		keepHistory      = flag.Bool("keep-history", false, "keep forked threads' histories after they are joined, so a finished run's whole thread tree stays inspectable (coordinator-process threads only)")
		inspect          = flag.String("inspect", "", "serve the inspection UI over an existing data directory and exit; does not run a workflow")
		jobTimeout       = flag.Duration("job-timeout", 0, "bound on a single work function call; 0 means no bound")
		commitInterval   = flag.Duration("commit-interval", 0, "coalesce the coordinator's and workers' transactional commits: hold a thread's transaction open and commit at most once per interval — fewer fsyncs for a crash-replayable tail; 0 uses the default (1s), negative commits every event. A thread still flushes when it blocks, heartbeats, or ends, so delivery is unaffected")
		preemptAfter     = flag.Duration("preempt-after", 0, "oversubscribe workers: when more threads are ready than a worker has slots, preempt one that has held its slot this long at its next checkpoint and reload it, so long-lived threads time-slice; 0 disables it")
		maxAttempts      = flag.Int("max-attempts", 0, "how many workers one job may be tried on before the run fails; 0 uses the default (5), below 1 means a single attempt")
		reconnectTimeout = flag.Duration("reconnect-timeout", 0, "how long a worker may be unreachable before its work is redispatched; 0 uses the default (2m), negative gives up at once")
		keepChannelData  = flag.Bool("keep-channel-data", false, "keep a settled activity's shared-channel streams instead of dropping them, for replaying a returned activity step by step while debugging")
		compression      = flag.String("compression", "", "storage codec for the durable streams this cluster creates: none | snappy | s2 | zstd; empty uses the default (zstd)")
		p2p              = flag.Bool("p2p", false, "peer-to-peer replication: the cluster's nodes form a durable-streams cluster and hold replicas of one another's streams, so a peer keeps the data when a node is lost")
		p2pRF            = flag.Int("p2p-replication-factor", 0, "with -p2p, how many nodes hold a copy of each stream; 0 uses the default (3)")
		verbose          = flag.Bool("v", false, "log at debug level")
		workflow         = flag.String("workflow", "", "which defined workflow to run; unneeded when the program defines only one")
		input            = flag.String("input", "", "the workflow's input as JSON, or @file to read it from a file; leave off to resume a run already in -dir")
		bench            = flag.String("bench", "", "run the benchmarks matching this regexp, defined with flow.DefineBenchmark, on one machine of each kind the target makes, keep the results for this build, and exit; a later run of the same build prefers the kind they found cheapest")
		prefer           = flag.String("prefer", "", "which machine kind to launch first, by the benchmarks -bench kept for this build: value (least cost per operation at today's prices, the default), fastest, or cheapest (per job-hour, benchmarks aside)")
		benchTime        = flag.Duration("benchtime", 30*time.Second, "with -bench, how long each benchmark loops in every slot")

		// Autoscaling, off unless -max-workers is set.
		maxWorkers    = flag.Int("max-workers", 0, "autoscale up to this many workers; 0 keeps the count fixed")
		minWorkers    = flag.Int("min-workers", 0, "when autoscaling, never drop below this many workers")
		jobsPerWorker = flag.Int("jobs-per-worker", 0, "when autoscaling, how much backlog one worker should carry; 0 means -concurrency, or if that is unset the most slots a live worker has")
		idleTimeout   = flag.Duration("idle-timeout", 0, "when autoscaling, how long a worker must be idle before it is retired; 0 means as long as the last worker took to boot")
		scaleInterval = flag.Duration("scale-interval", 0, "when autoscaling, how often the policy is evaluated")
		maxScaleStep  = flag.Int("max-scale-step", 0, "when autoscaling, the most workers one decision may add")
	)
	registerProviderFlags(flag.CommandLine)
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)
	demoteStdLog(log, "tshttpproxy: ")

	// -inspect serves the UI over a stopped run's data directory and runs no
	// workflow, so it short-circuits the rest.
	if *inspect != "" {
		addr := listenAddr(*ui)
		if addr == "" {
			addr = "127.0.0.1:8080"
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		if err := Inspect(ctx, *inspect, addr, log); err != nil {
			log.Error("wings: inspect", "err", err)
			os.Exit(1)
		}
		return
	}

	// A worker is this same binary with no workflow to run, so it must not be
	// asked to choose one.
	var (
		w       flow.WorkflowInfo
		payload []byte
		// unchosen is why no workflow was picked when nothing asked for one; the
		// unfinished runs are resumed instead, if there are any.
		unchosen error
	)
	if !isWorkerProcess() && *bench == "" {
		var err error
		if w, err = chooseWorkflow(*workflow, flow.Workflows()); err != nil {
			if *workflow != "" || *input != "" || len(flow.Workflows()) == 0 {
				fmt.Fprintf(os.Stderr, "wings: %v\n", err)
				os.Exit(2)
			}
			unchosen = err
		} else if payload, err = readInput(*input, w); err != nil {
			fmt.Fprintf(os.Stderr, "wings: %v\n", err)
			os.Exit(2)
		}
	}

	comp, err := parseCompression(*compression)
	if err != nil {
		fmt.Fprintf(os.Stderr, "wings: %v\n", err)
		os.Exit(2)
	}

	given := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { given[f.Name] = true })
	cfg := Config{
		Inherit:           true,
		given:             given,
		Workers:           *workers,
		Concurrency:       *concurrency,
		CPUsPerJob:        *cpusPerJob,
		CoresPerJob:       *coresPerJob,
		MemoryPerJob:      *memPerJob,
		FillCPU:           *fillCPU,
		Prefer:            Preference(*prefer),
		Dir:               *dir,
		LocalSharedBroker: *localShared,
		UI:                listenAddr(*ui),
		RetainHistory:     *keepHistory,
		RetainChannelData: *keepChannelData,
		JobTimeout:        *jobTimeout,
		CommitInterval:    *commitInterval,
		PreemptAfter:      *preemptAfter,
		MaxAttempts:       *maxAttempts,
		ReconnectTimeout:  *reconnectTimeout,
		Compression:       comp,
		Logger:            log,
		P2P:               p2pConfig(*p2p, *p2pRF),
		Scaling: Scaling{
			Min:           *minWorkers,
			Max:           *maxWorkers,
			JobsPerWorker: *jobsPerWorker,
			IdleTimeout:   *idleTimeout,
			Interval:      *scaleInterval,
			MaxStep:       *maxScaleStep,
		},
	}

	switch strings.ToLower(*target) {
	case "inprocess", "inproc", "":
		cfg.Target = InProcess()
	case "local", "localprocess":
		cfg.Target = LocalProcess()
	case "remote", "cloud":
		// A provisioner supplied in code wins; otherwise -provider chooses.
		prov := opts.Provisioner
		if prov == nil {
			var err error
			if prov, err = resolveProvider(*provider, mixClouds(*mix, *p2p)); err != nil {
				fmt.Fprintf(os.Stderr, "wings: %v\n", err)
				os.Exit(2)
			}
		}
		cfg.Target = Remote(prov)
	default:
		fmt.Fprintf(os.Stderr, "wings: unknown -target %q; want inprocess, local or remote\n", *target)
		os.Exit(2)
	}

	// Teardown gets a fresh context so an interrupt still deletes machines.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if !isWorkerProcess() {
		unhook := context.AfterFunc(ctx, func() { log.Info("wings: interrupted; shutting down gracefully...") })
		defer unhook()
	}

	if *bench != "" && !isWorkerProcess() {
		if err := Bench(ctx, cfg, *bench, *benchTime); err != nil {
			log.Error("wings: bench", "err", err)
			os.Exit(1)
		}
		return
	}

	c, err := Start(ctx, cfg)
	if err != nil {
		log.Error("wings: start", "err", err)
		os.Exit(1)
	}

	var runErr error
	if unchosen != nil {
		var resumed int
		resumed, runErr = c.resumeRuns(ctx, "")
		if resumed == 0 && runErr == nil {
			_ = c.Stop(context.Background())
			fmt.Fprintf(os.Stderr, "wings: %v\n", unchosen)
			os.Exit(2)
		}
	} else {
		// The runs a previous coordinator left are carried on beside the chosen one.
		resumed := make(chan error, 1)
		go func() {
			_, err := c.resumeRuns(ctx, w.Name)
			resumed <- err
		}()
		runErr = c.runWorkflow(ctx, w.Name, payload)
		runErr = errors.Join(runErr, <-resumed)
	}
	stopErr := c.Stop(context.Background())

	if runErr != nil && ctx.Err() != nil && errors.Is(runErr, context.Canceled) {
		log.Info("wings: interrupted; the run resumes from where it was on the next start over this -dir",
			"name", w.Name)
		if stopErr != nil {
			log.Error("wings: stop", "err", stopErr)
		}
		os.Exit(130)
	}
	if runErr != nil {
		log.Error("wings: workflow", "name", w.Name, "err", runErr)
		if stopErr != nil {
			log.Error("wings: stop", "err", stopErr)
		}
		os.Exit(1)
	}
	if stopErr != nil {
		log.Error("wings: stop", "err", stopErr)
		os.Exit(1)
	}
}

// p2pConfig turns the -p2p flags into a [Config.P2P], or nil when off. The
// overlay is driven by HEADSCALE_URL and HEADSCALE_PRE_AUTH_KEY (a .env file is
// loaded if present), so a hosted control plane needs no flag.
func p2pConfig(on bool, rf int) *P2P {
	if !on {
		return nil
	}
	return &P2P{
		ReplicationFactor: rf,
		OverlayControl:    os.Getenv(envHeadscaleURL),
		OverlayAuthKey:    os.Getenv(envHeadscaleAuthKey),
	}
}

// listenAddr normalizes a UI/inspect listen address so it is easy to expose: a
// bare port ("8080") becomes ":8080", which binds every interface — reachable
// over Tailscale or a LAN — as does ":8080" or "0.0.0.0:8080". A host-qualified
// address like "127.0.0.1:8080" is left alone and stays local. Empty is empty.
func listenAddr(s string) string {
	if s == "" || strings.Contains(s, ":") {
		return s
	}
	return ":" + s
}

// chooseWorkflow picks which defined workflow to run: the only one, or the one
// -workflow names when there are several.
func chooseWorkflow(name string, defined []flow.WorkflowInfo) (flow.WorkflowInfo, error) {
	if len(defined) == 0 {
		return flow.WorkflowInfo{}, errors.New("no root is declared in this program; " +
			"declare one at package scope with flow.Main")
	}
	if name == "" {
		if len(defined) == 1 {
			return defined[0], nil
		}
		return flow.WorkflowInfo{}, fmt.Errorf("this program defines %d workflows; pick one with -workflow: %s",
			len(defined), workflowNames(defined))
	}
	for _, w := range defined {
		if w.Name == name {
			return w, nil
		}
	}
	return flow.WorkflowInfo{}, fmt.Errorf("no workflow %q is defined in this program; it defines: %s",
		name, workflowNames(defined))
}

func workflowNames(ws []flow.WorkflowInfo) string {
	names := make([]string, len(ws))
	for i, w := range ws {
		names[i] = w.Name
	}
	return strings.Join(names, ", ")
}

// readInput turns the -input flag into the workflow's input JSON: the text
// itself, or the contents of a file named with a leading @. Empty is nil.
func readInput(flagValue string, w flow.WorkflowInfo) ([]byte, error) {
	if flagValue == "" {
		return nil, nil
	}
	if w.Input == nil {
		return nil, fmt.Errorf("workflow %s takes no input, and -input was given", w.Name)
	}
	if path, ok := strings.CutPrefix(flagValue, "@"); ok {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read -input file: %w", err)
		}
		return b, nil
	}
	return []byte(flagValue), nil
}

// mixClouds is whether -provider auto mixes clouds, by -mix and -p2p.
func mixClouds(mix string, p2p bool) bool {
	switch mix {
	case "on":
		return true
	case "off":
		return false
	}
	return !p2p
}
