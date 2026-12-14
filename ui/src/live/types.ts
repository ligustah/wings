// The state the coordinator streams, as dashboard.go encodes it. A field Go
// omits when empty is optional here; a time is an RFC 3339 string.

export interface State {
  status: Status;
  /** Recorded runs' status, by name. */
  runs?: Record<string, RunStatus>;
  error?: string;

  // The overview.
  workers?: Record<string, Worker>;
  booting?: BootingMachine[];
  /** Outstanding jobs, by job id; only the run's own in the run view. */
  pending?: Record<string, Job>;
  sched?: Sched;

  run?: { name: string; threads?: Record<string, ThreadInfo> };
  streams?: Streams;
}

export interface Status {
  target: string;
  dir: string;
  workers: number;
  outstanding: number;
  minWorkers: number;
  maxWorkers: number;
  /** Configured slots per worker; 0 lets each worker decide. */
  concurrency: number;
  spentUSD?: number;
}

export type RunStatus = "running" | "completed" | "failed" | "suspended" | "backoff";

export interface ThreadInfo {
  id: string;
  parent?: string;
  fn?: string;
  status: RunStatus;
  attempts: number;
  start?: string;
  last?: string;
  /** Offset after the thread's latest event. */
  end: number;
}

export type JobState = "queued" | "requeued" | "dispatched" | "running" | "blocked" | "evicted" | "yielded";

export interface Job {
  fn?: string;
  run?: string;
  thread?: string;
  attempt: number;
  worker?: string;
  state: JobState;
  since: string;
  started?: string;
  beat?: string;
  progress?: string;
  report?: Report;
  moves?: number;
  stateBytes?: number;
}

export interface Report {
  done?: number;
  total?: number;
  note?: string;
  /** Units per second, and when it finishes at that rate. */
  rate?: number;
  eta?: string;
}

export interface BootingMachine {
  lease?: string;
  type?: string;
  phase: "provisioning" | "starting";
  since: string;
}

export interface Worker {
  kind: string;
  inflight: number;
  draining?: boolean;
  emptying?: boolean;
  dead?: boolean;
  pricePerHour?: number;
  idleSince?: string;
  stats?: WorkerStats;
  metrics?: WorkerMetrics;
  advice?: { slots: number; cpus: number; suggested: number };
}

export interface WorkerStats {
  slots: number;
  waiting: number;
  cpus: number;
  cpu: number;
  load?: number;
  heapMB: number;
  mappedMB: number;
  goroutines: number;
}

/** Quantiles of a histogram, in seconds, each the upper bound of its bucket. */
export interface WaitSummary {
  n: number;
  p50: number;
  p95: number;
  max: number;
}

/** A rate averaged over the last 1, 5 and 15 minutes. */
export type Trend = [number, number, number];

export interface WorkerMetrics {
  queued: number;
  ready: number;
  oldestWait: number;
  slotWait: WaitSummary;
  resumeWait: WaitSummary;
  schedP99: number;
  gcShare: number;
  txRate: number;
  txP95: number;
  openTx: number;
  trends?: Record<"slotTakes" | "allocRate" | "txRate" | "txAbortRate" | "appendRate" | "readRate", Trend>;
}

export interface Sched {
  /** Samples by their time in Unix milliseconds, oldest first. */
  series?: Record<string, Sample>;
  workers?: Record<string, SchedWorker>;
  funcs?: Record<string, SchedFunc>;
  waits: DurSummary;
  threads: {
    windowMs: number;
    moves?: Record<string, number>;
    startWaits?: Record<string, WaitSummary>;
    movesPerJob: WaitSummary;
    moveBytes?: Record<string, WaitSummary>;
  };
}

export interface Sample {
  slots: number;
  total: { running: number; blocked: number; queued: number; unplaced?: number };
  misplaced: number;
}

export interface SchedWorker {
  busy: number;
  blocked: number;
  queued: number;
  utilization?: number;
  idle: number;
  /** Share of its CPUs kept busy, by Unix milliseconds, oldest first. */
  cpu?: Record<string, number>;
}

export interface SchedFunc {
  running: number;
  blocked: number;
  queued: number;
  unplaced: number;
  runs: DurSummary;
}

export interface DurSummary {
  n: number;
  p50Ms: number;
  p95Ms: number;
  maxMs: number;
}

export interface Streams {
  count: number;
  groups?: Record<string, StreamGroup>;
  top?: Record<string, StreamStats>;
  txCommit: number;
  txAbort: number;
  txRate: Trend;
  txMeanMs: number;
}

export type StreamGroup = StreamStats & { streams: number };

export interface StreamStats {
  totals: {
    appendRecords: number;
    appendBytes: number;
    readRecords: number;
    belowFloor?: number;
    hw: number;
    lso: number;
    openTx?: number;
  };
  rate: { appendRecords: Trend; appendBytes: Trend; readRecords: Trend };
}
