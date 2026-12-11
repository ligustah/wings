package wings

import (
	"fmt"
	"time"
)

// configStateStream holds the settings the cluster last ran with, under one key.
const configStateStream = statePrefix + "config"

const settingsKey = "settings"

// settings is the part of a [Config] a cluster keeps across coordinators: how
// big the fleet is and how it runs work. Where it runs, its data directory and
// anything secret are the starting process's own and are not kept.
type settings struct {
	Key               string        `json:"key"`
	Workers           int           `json:"workers,omitempty"`
	Scaling           Scaling       `json:"scaling"`
	Concurrency       int           `json:"concurrency,omitempty"`
	CPUsPerJob        float64       `json:"cpusPerJob,omitempty"`
	CoresPerJob       float64       `json:"coresPerJob,omitempty"`
	MemoryPerJob      float64       `json:"memoryPerJob,omitempty"`
	FillCPU           bool          `json:"fillCPU,omitempty"`
	RetainHistory     bool          `json:"retainHistory,omitempty"`
	RetainChannelData bool          `json:"retainChannelData,omitempty"`
	JobTimeout        time.Duration `json:"jobTimeout,omitempty"`
	ReconnectTimeout  time.Duration `json:"reconnectTimeout,omitempty"`
	MaxAttempts       int           `json:"maxAttempts,omitempty"`
	Compression       Compression   `json:"compression,omitempty"`
	CommitInterval    time.Duration `json:"commitInterval,omitempty"`
	PreemptAfter      time.Duration `json:"preemptAfter,omitempty"`
	Prefer            Preference    `json:"prefer,omitempty"`
}

func (s settings) stateKey() string { return s.Key }
func (s settings) removed() bool    { return false }

func noSettings(string) settings { return settings{} }

// settingsOf is the settings cfg asks for, defaults left unfilled.
func settingsOf(cfg Config) settings {
	return settings{
		Key: settingsKey, Workers: cfg.Workers, Scaling: cfg.Scaling,
		Concurrency: cfg.Concurrency, CPUsPerJob: cfg.CPUsPerJob, CoresPerJob: cfg.CoresPerJob,
		MemoryPerJob: cfg.MemoryPerJob, FillCPU: cfg.FillCPU,
		RetainHistory: cfg.RetainHistory, RetainChannelData: cfg.RetainChannelData,
		JobTimeout: cfg.JobTimeout, ReconnectTimeout: cfg.ReconnectTimeout, MaxAttempts: cfg.MaxAttempts,
		Compression: cfg.Compression, CommitInterval: cfg.CommitInterval, PreemptAfter: cfg.PreemptAfter,
		Prefer: cfg.Prefer,
	}
}

// inherit fills each setting cfg leaves zero, and its caller did not name in
// given, from the recorded one. The fleet's size is one setting: a worker count
// asked for now replaces a recorded scaling policy, and the reverse.
func (cfg *Config) inherit(s settings, given map[string]bool) {
	scalingGiven := cfg.Scaling != (Scaling{})
	for _, f := range []string{"min-workers", "max-workers", "jobs-per-worker", "idle-timeout", "scale-interval", "max-scale-step"} {
		scalingGiven = scalingGiven || given[f]
	}
	if cfg.Workers == 0 && !given["workers"] && !scalingGiven {
		cfg.Workers, cfg.Scaling = s.Workers, s.Scaling
	}
	take(&cfg.Concurrency, s.Concurrency, given["concurrency"])
	if cfg.CPUsPerJob == 0 && cfg.CoresPerJob == 0 && !given["cpus-per-job"] && !given["cores-per-job"] {
		cfg.CPUsPerJob, cfg.CoresPerJob = s.CPUsPerJob, s.CoresPerJob
	}
	take(&cfg.MemoryPerJob, s.MemoryPerJob, given["mem-per-job"])
	take(&cfg.FillCPU, s.FillCPU, given["fill-cpu"])
	take(&cfg.RetainHistory, s.RetainHistory, given["keep-history"])
	take(&cfg.RetainChannelData, s.RetainChannelData, given["keep-channel-data"])
	take(&cfg.JobTimeout, s.JobTimeout, given["job-timeout"])
	take(&cfg.ReconnectTimeout, s.ReconnectTimeout, given["reconnect-timeout"])
	take(&cfg.MaxAttempts, s.MaxAttempts, given["max-attempts"])
	take(&cfg.Compression, s.Compression, given["compression"])
	take(&cfg.CommitInterval, s.CommitInterval, given["commit-interval"])
	take(&cfg.PreemptAfter, s.PreemptAfter, given["preempt-after"])
	take(&cfg.Prefer, s.Prefer, given["prefer"])
}

func take[T comparable](field *T, recorded T, given bool) {
	var zero T
	if *field == zero && !given {
		*field = recorded
	}
}

// settle is cfg as the cluster runs it, defaults filled in, and whether its
// workers size themselves.
func settle(cfg Config) (Config, bool, error) {
	if err := cfg.Scaling.validate(); err != nil {
		return cfg, false, err
	}
	if !cfg.Prefer.valid() {
		return cfg, false, fmt.Errorf("wings: prefer %q: want value, fastest or cheapest", cfg.Prefer)
	}
	// A fixed worker count is a policy of that many kept at that many, so a lost
	// machine is replaced rather than left short until Stop.
	if !cfg.Scaling.enabled() {
		cfg.Scaling = fixedFleet(cfg.workers())
	}
	vary := cfg.Concurrency == 0 && cfg.Scaling.JobsPerWorker < 1
	cfg.Scaling = cfg.Scaling.withDefaults(cfg.Concurrency)
	return cfg, vary, nil
}
