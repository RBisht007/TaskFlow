import { useCallback, useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertCircle,
  ArrowUpRight,
  BarChart3,
  Boxes,
  Check,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  CircleHelp,
  Clock3,
  Command,
  Database,
  Fingerprint,
  Gauge,
  KeyRound,
  LayoutDashboard,
  LoaderCircle,
  LockKeyhole,
  LogOut,
  Plus,
  RefreshCw,
  RotateCcw,
  Server,
  ShieldCheck,
  ShieldAlert,
  TimerReset,
  Trash2,
  Workflow,
  X,
} from "lucide-react";
import {
  ApiError,
  apiJson,
  apiText,
  endpoints,
  parsePrometheus,
  type Health,
  type Job,
  type JobAttempt,
  type Page,
  type PrometheusSample,
  type Queue,
  type Schedule,
  type Worker,
} from "./lib/api";

type Section = "overview" | "jobs" | "queues" | "workers" | "dlq" | "scheduler" | "analytics";
type RequestState = "idle" | "loading" | "ready" | "error";
type IconType = typeof LayoutDashboard;

const navigation: { id: Section; label: string; icon: IconType }[] = [
  { id: "overview", label: "Overview", icon: LayoutDashboard },
  { id: "jobs", label: "Jobs", icon: Workflow },
  { id: "queues", label: "Queues", icon: Boxes },
  { id: "workers", label: "Workers", icon: Server },
  { id: "dlq", label: "Dead letters", icon: ShieldAlert },
  { id: "scheduler", label: "Scheduler", icon: TimerReset },
  { id: "analytics", label: "Analytics", icon: BarChart3 },
];

const pageMeta: Record<Section, { title: string; description: string; eyebrow: string }> = {
  overview: {
    title: "System overview",
    description: "A live snapshot of your TaskFlow control plane.",
    eyebrow: "CONTROL ROOM",
  },
  jobs: {
    title: "Jobs",
    description: "Inspect, submit, and manage tenant jobs.",
    eyebrow: "WORKLOADS",
  },
  queues: {
    title: "Queue status",
    description: "Job distribution by queue and execution state.",
    eyebrow: "CAPACITY",
  },
  workers: {
    title: "Worker status",
    description: "Workers currently holding active jobs.",
    eyebrow: "RUNTIME",
  },
  dlq: {
    title: "Dead-letter queue",
    description: "Review failed jobs and replay recoverable work.",
    eyebrow: "RECOVERY",
  },
  scheduler: {
    title: "Scheduler",
    description: "Manage recurring schedules and upcoming runs.",
    eyebrow: "AUTOMATION",
  },
  analytics: {
    title: "Analytics & performance",
    description: "Prometheus metrics currently exposed by your API.",
    eyebrow: "OBSERVABILITY",
  },
};

function errorMessage(error: unknown): string {
  if (error instanceof ApiError) {
    return error.status === 401 || error.status === 403
      ? `${error.message}. Check that your API key has the required role.`
      : error.message;
  }
  return error instanceof Error ? error.message : "The API request failed.";
}

function applyResult<T>(
  result: PromiseSettledResult<T>,
  setter: (value: T) => void,
  label: string,
  failures: string[],
): void {
  if (result.status === "fulfilled") {
    setter(result.value);
  } else {
    failures.push(`${label}: ${errorMessage(result.reason)}`);
  }
}

function formatDate(value: string | null | undefined): string {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime())
    ? value
    : new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" }).format(date);
}

function formatNumber(value: number): string {
  if (!Number.isFinite(value)) return String(value);
  return new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(value);
}

function statusStyle(status: string): string {
  const value = status.toLowerCase();
  if (["succeeded", "active", "ready", "enabled", "delivered"].includes(value)) {
    return "status status-success";
  }
  if (["running", "queued", "pending"].includes(value)) return "status status-live";
  if (["failed", "error", "disabled"].includes(value)) return "status status-danger";
  if (["cancelled", "canceled"].includes(value)) return "status status-muted";
  return "status";
}

function StatusPill({ value }: { value: string }) {
  return (
    <span className={statusStyle(value)}>
      <span className="status-dot" />
      {value}
    </span>
  );
}

function SectionHeading({
  eyebrow,
  title,
  description,
  action,
}: {
  eyebrow: string;
  title: string;
  description: string;
  action?: React.ReactNode;
}) {
  return (
    <div className="section-heading">
      <div>
        <div className="eyebrow">{eyebrow}</div>
        <h1>{title}</h1>
        <p>{description}</p>
      </div>
      {action}
    </div>
  );
}

function EmptyState({
  icon: Icon = CircleHelp,
  title,
  description,
}: {
  icon?: IconType;
  title: string;
  description: string;
}) {
  return (
    <div className="empty-state">
      <div className="empty-icon">
        <Icon size={20} />
      </div>
      <strong>{title}</strong>
      <p>{description}</p>
    </div>
  );
}

function RequestError({ message, onRetry }: { message: string; onRetry: () => void }) {
  return (
    <div className="error-banner" role="alert">
      <AlertCircle size={17} />
      <span>{message}</span>
      <button className="button button-quiet button-small" onClick={onRetry}>
        Retry
      </button>
    </div>
  );
}

function MetricCard({
  label,
  value,
  detail,
  icon: Icon,
  accent = false,
}: {
  label: string;
  value: string | number;
  detail: string;
  icon: IconType;
  accent?: boolean;
}) {
  return (
    <article className={`metric-card ${accent ? "metric-card-accent" : ""}`}>
      <div className="metric-card-top">
        <span>{label}</span>
        <Icon size={17} />
      </div>
      <div className="metric-value">{value}</div>
      <div className="metric-detail">{detail}</div>
    </article>
  );
}

function TableFrame({ children }: { children: React.ReactNode }) {
  return <div className="table-scroll"><table>{children}</table></div>;
}

export default function App() {
  const [apiKey, setApiKey] = useState(() => sessionStorage.getItem("taskflow-api-key") ?? "");
  const [keyInput, setKeyInput] = useState("");
  const [section, setSection] = useState<Section>("overview");
  const [requestState, setRequestState] = useState<RequestState>("idle");
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [refreshVersion, setRefreshVersion] = useState(0);
  const [health, setHealth] = useState<Health | null>(null);
  const [jobs, setJobs] = useState<Page<Job> | null>(null);
  const [queues, setQueues] = useState<Page<Queue> | null>(null);
  const [workers, setWorkers] = useState<Page<Worker> | null>(null);
  const [deadLetters, setDeadLetters] = useState<Page<Job> | null>(null);
  const [schedules, setSchedules] = useState<Page<Schedule> | null>(null);
  const [metrics, setMetrics] = useState<PrometheusSample[] | null>(null);
  const [selectedJob, setSelectedJob] = useState<Job | null>(null);
  const [attempts, setAttempts] = useState<Page<JobAttempt> | null>(null);
  const [selectedQueue, setSelectedQueue] = useState<Queue | null>(null);
  const [offset, setOffset] = useState(0);
  const [showJobForm, setShowJobForm] = useState(false);
  const [showScheduleForm, setShowScheduleForm] = useState(false);
  const [jobType, setJobType] = useState("");
  const [jobQueue, setJobQueue] = useState("default");
  const [scheduleName, setScheduleName] = useState("");
  const [scheduleQueue, setScheduleQueue] = useState("default");
  const [scheduleCron, setScheduleCron] = useState("0 * * * *");
  const [scheduleTimezone, setScheduleTimezone] = useState("UTC");
  const [scheduleTaskType, setScheduleTaskType] = useState("");
  const [busyAction, setBusyAction] = useState("");

  const meta = pageMeta[section];
  const connected = Boolean(apiKey);

  const refresh = useCallback(() => setRefreshVersion((value) => value + 1), []);

  useEffect(() => {
    if (!apiKey) {
      setRequestState("idle");
      return;
    }

    let active = true;
    setRequestState("loading");
    setError("");

    const load = async () => {
      try {
        if (section === "overview") {
          const results = await Promise.allSettled([
            apiJson<Health>(endpoints.health, apiKey),
            apiJson<Page<Job>>(`${endpoints.jobs}?limit=50&offset=0`, apiKey),
            apiJson<Page<Queue>>(`${endpoints.queues}?limit=50&offset=0`, apiKey),
            apiJson<Page<Worker>>(`${endpoints.workers}?limit=50&offset=0`, apiKey),
            apiJson<Page<Job>>(`${endpoints.dlq}?limit=50&offset=0`, apiKey),
          ] as const);
          if (!active) return;
          const failures: string[] = [];
          applyResult(results[0], setHealth, "System health", failures);
          applyResult(results[1], setJobs, "Jobs", failures);
          applyResult(results[2], setQueues, "Queues", failures);
          applyResult(results[3], setWorkers, "Workers", failures);
          applyResult(results[4], setDeadLetters, "DLQ", failures);
          setError(failures.join(" · "));
        } else if (section === "jobs") {
          const page = await apiJson<Page<Job>>(`${endpoints.jobs}?limit=50&offset=${offset}`, apiKey);
          if (!active) return;
          setJobs(page);
        } else if (section === "queues") {
          const page = await apiJson<Page<Queue>>(`${endpoints.queues}?limit=100&offset=0`, apiKey);
          if (!active) return;
          setQueues(page);
          setSelectedQueue(null);
        } else if (section === "workers") {
          setWorkers(await apiJson<Page<Worker>>(`${endpoints.workers}?limit=100&offset=0`, apiKey));
        } else if (section === "dlq") {
          setDeadLetters(await apiJson<Page<Job>>(`${endpoints.dlq}?limit=50&offset=${offset}`, apiKey));
        } else if (section === "scheduler") {
          setSchedules(await apiJson<Page<Schedule>>(`${endpoints.schedules}?limit=100&offset=0`, apiKey));
        } else if (section === "analytics") {
          const exposition = await apiText(endpoints.metrics, apiKey);
          if (!active) return;
          setMetrics(parsePrometheus(exposition));
        }
        if (active) setRequestState("ready");
      } catch (reason) {
        if (!active) return;
        setRequestState("error");
        setError(errorMessage(reason));
      }
    };

    void load();
    return () => {
      active = false;
    };
  }, [apiKey, offset, refreshVersion, section]);

  useEffect(() => {
    if (!apiKey || section !== "overview") return;
    const timer = window.setInterval(refresh, 30_000);
    return () => window.clearInterval(timer);
  }, [apiKey, refresh, section]);

  const metricFamilies = useMemo(
    () => new Set((metrics ?? []).map((sample) => sample.name)).size,
    [metrics],
  );

  async function connect(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const value = keyInput.trim();
    if (!value) return;
    sessionStorage.setItem("taskflow-api-key", value);
    setApiKey(value);
    setKeyInput("");
  }

  function disconnect() {
    sessionStorage.removeItem("taskflow-api-key");
    setApiKey("");
    setHealth(null);
    setJobs(null);
    setQueues(null);
    setWorkers(null);
    setDeadLetters(null);
    setSchedules(null);
    setMetrics(null);
    setSelectedJob(null);
    setNotice("");
  }

  async function selectJob(job: Job) {
    if (!apiKey) return;
    setSelectedJob(job);
    setAttempts(null);
    try {
      const [detail, history] = await Promise.all([
        apiJson<Job>(`${endpoints.jobs}/${job.id}`, apiKey),
        apiJson<Page<JobAttempt>>(`${endpoints.jobs}/${job.id}/attempts?limit=50&offset=0`, apiKey),
      ]);
      setSelectedJob(detail);
      setAttempts(history);
    } catch (reason) {
      setError(errorMessage(reason));
    }
  }

  async function selectQueue(queue: Queue) {
    if (!apiKey) return;
    try {
      const detail = await apiJson<Queue>(`${endpoints.queues}/${encodeURIComponent(queue.name)}`, apiKey);
      setSelectedQueue(detail);
    } catch (reason) {
      setError(errorMessage(reason));
    }
  }

  async function createJob(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusyAction("create-job");
    setError("");
    try {
      const job = await apiJson<Job>(endpoints.jobs, apiKey, {
        method: "POST",
        body: JSON.stringify({ queue_name: jobQueue, payload: { task_type: jobType.trim() } }),
      });
      setShowJobForm(false);
      setJobType("");
      setNotice(`Job ${job.id} submitted.`);
      setSection("jobs");
      setOffset(0);
      refresh();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyAction("");
    }
  }

  async function cancelJob(job: Job) {
    setBusyAction(job.id);
    try {
      await apiJson<{ status: string }>(`${endpoints.jobs}/${job.id}/cancel`, apiKey, { method: "POST" });
      setNotice(`Job ${job.id} cancelled.`);
      refresh();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyAction("");
    }
  }

  async function replayJob(job: Job) {
    setBusyAction(job.id);
    try {
      const replay = await apiJson<Job>(`${endpoints.dlq}/${job.id}/replay`, apiKey, { method: "POST" });
      setNotice(`Replay submitted as job ${replay.id}.`);
      refresh();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyAction("");
    }
  }

  async function createSchedule(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusyAction("create-schedule");
    try {
      await apiJson<Schedule>(endpoints.schedules, apiKey, {
        method: "POST",
        body: JSON.stringify({
          name: scheduleName.trim(),
          queue_name: scheduleQueue,
          cron_expression: scheduleCron.trim(),
          timezone: scheduleTimezone.trim(),
          payload: { task_type: scheduleTaskType.trim() },
        }),
      });
      setNotice(`Schedule "${scheduleName}" created.`);
      setScheduleName("");
      setScheduleTaskType("");
      setShowScheduleForm(false);
      refresh();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyAction("");
    }
  }

  async function cancelSchedule(schedule: Schedule) {
    setBusyAction(schedule.id);
    try {
      await apiJson<{ status: string }>(`${endpoints.schedules}/${schedule.id}`, apiKey, {
        method: "DELETE",
      });
      setNotice(`Schedule "${schedule.name}" disabled.`);
      refresh();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyAction("");
    }
  }

  function renderOverview() {
    const apiOnline = health?.status === "ready";
    return (
      <>
        <div className="overview-banner">
          <div className="overview-banner-copy">
            <div className="eyebrow">YOUR TASK PIPELINE</div>
            <h2>Everything in motion.</h2>
            <p>Live workload and runtime state from the TaskFlow API.</p>
          </div>
          <div className="overview-health">
            <span className={`health-orb ${apiOnline ? "health-online" : ""}`} />
            <div>
              <strong>{apiOnline ? "All systems operational" : "Health check unavailable"}</strong>
              <span>{apiOnline ? "PostgreSQL and Redis are ready" : "Readiness endpoint did not report ready"}</span>
            </div>
            <Activity size={20} />
          </div>
          <div className="banner-grid" aria-hidden="true" />
        </div>
        {error && <RequestError message={error} onRetry={refresh} />}
        <div className="metric-grid">
          <MetricCard label="Total jobs" value={jobs?.total ?? "—"} detail="Tenant jobs in API" icon={Workflow} accent />
          <MetricCard label="Queues" value={queues?.total ?? "—"} detail="Queues with recorded jobs" icon={Boxes} />
          <MetricCard label="Active workers" value={workers?.total ?? "—"} detail="Workers holding active jobs" icon={Server} />
          <MetricCard label="Dead letters" value={deadLetters?.total ?? "—"} detail="Failed jobs requiring attention" icon={ShieldAlert} />
        </div>
        <div className="content-grid overview-content">
          <section className="panel">
            <div className="panel-heading">
              <div><h3>Recent jobs</h3><p>Latest records returned by the jobs API</p></div>
              <button className="text-button" onClick={() => setSection("jobs")}>View all <ArrowUpRight size={14} /></button>
            </div>
            {jobs?.items.length ? (
              <TableFrame>
                <thead><tr><th>Job</th><th>Queue</th><th>Status</th><th>Created</th></tr></thead>
                <tbody>{jobs.items.slice(0, 6).map((job) => (
                  <tr key={job.id} onClick={() => { setSection("jobs"); void selectJob(job); }}>
                    <td><span className="job-id">{job.id.slice(0, 8)}</span><span className="table-sub">{String(job.payload.task_type ?? "unknown task")}</span></td>
                    <td><span className="queue-chip">{job.queue_name}</span></td>
                    <td><StatusPill value={job.status} /></td>
                    <td className="muted-cell">{formatDate(job.created_at)}</td>
                  </tr>
                ))}</tbody>
              </TableFrame>
            ) : requestState === "loading" ? <LoadingState /> : (
              <EmptyState icon={Workflow} title="No jobs yet" description="Submitted jobs will appear here as soon as the API has them." />
            )}
          </section>
          <section className="panel">
            <div className="panel-heading">
              <div><h3>Queue activity</h3><p>Job counts by queue and state</p></div>
              <button className="text-button" onClick={() => setSection("queues")}>Queues <ArrowUpRight size={14} /></button>
            </div>
            {queues?.items.length ? (
              <div className="queue-list">{queues.items.slice(0, 5).map((queue) => {
                const count = Object.values(queue.jobs_by_status).reduce((sum, value) => sum + value, 0);
                return (
                  <button className="queue-row" key={queue.name} onClick={() => { setSection("queues"); void selectQueue(queue); }}>
                    <span className="queue-mark"><Boxes size={16} /></span>
                    <span className="queue-info"><strong>{queue.name}</strong><small>{count} {count === 1 ? "job" : "jobs"}</small></span>
                    <span className="queue-breakdown">{Object.entries(queue.jobs_by_status).map(([status, value]) => (
                      <span key={status} title={`${value} ${status}`}>{value}<i className={`dot-${status}`} /></span>
                    ))}</span>
                    <ChevronRight size={15} />
                  </button>
                );
              })}</div>
            ) : requestState === "loading" ? <LoadingState /> : (
              <EmptyState icon={Boxes} title="No queue activity" description="Queues are listed after jobs have been recorded." />
            )}
          </section>
        </div>
        <div className="footnote"><ShieldCheck size={14} /> All data is tenant-scoped by the authenticated API key.</div>
      </>
    );
  }

  function renderJobs() {
    return (
      <>
        {error && <RequestError message={error} onRetry={refresh} />}
        <section className="panel">
          <div className="panel-heading">
            <div><h3>Job ledger</h3><p>{jobs ? `${jobs.total} total records · page size ${jobs.limit}` : "Loading job records"}</p></div>
            <div className="panel-actions">
              <button className="button button-secondary" onClick={refresh}><RefreshCw size={15} /> Refresh</button>
              <button className="button button-primary" onClick={() => setShowJobForm(true)}><Plus size={16} /> Submit job</button>
            </div>
          </div>
          {jobs?.items.length ? (
            <TableFrame>
              <thead><tr><th>Job / task</th><th>Queue</th><th>Priority</th><th>Status</th><th>Created</th><th /></tr></thead>
              <tbody>{jobs.items.map((job) => (
                <tr key={job.id} className={selectedJob?.id === job.id ? "row-selected" : ""}>
                  <td><button className="cell-button" onClick={() => void selectJob(job)}><span className="job-id">{job.id.slice(0, 8)}</span><span className="table-sub">{String(job.payload.task_type ?? "unknown task")}</span></button></td>
                  <td><span className="queue-chip">{job.queue_name}</span></td>
                  <td className="capitalize">{job.priority}</td>
                  <td><StatusPill value={job.status} /></td>
                  <td className="muted-cell">{formatDate(job.created_at)}</td>
                  <td>{job.status === "queued" && <button className="icon-button danger-hover" title="Cancel queued job" aria-label={`Cancel job ${job.id}`} disabled={busyAction === job.id} onClick={() => void cancelJob(job)}><X size={15} /></button>}</td>
                </tr>
              ))}</tbody>
            </TableFrame>
          ) : requestState === "loading" ? <LoadingState /> : (
            <EmptyState icon={Workflow} title="No jobs found" description="Submit a job to start processing work through TaskFlow." />
          )}
          <div className="pagination">
            <span>{jobs ? `Showing ${jobs.items.length} of ${jobs.total}` : "—"}</span>
            <div>
              <button className="icon-button" disabled={!jobs || jobs.offset === 0} onClick={() => setOffset(Math.max(0, offset - 50))} aria-label="Previous page"><ChevronLeft size={17} /></button>
              <button className="icon-button" disabled={!jobs || jobs.offset + jobs.items.length >= jobs.total} onClick={() => setOffset(offset + 50)} aria-label="Next page"><ChevronRight size={17} /></button>
            </div>
          </div>
        </section>
        {selectedJob && (
          <section className="panel detail-panel">
            <div className="panel-heading">
              <div><h3>Job details <span className="job-id">{selectedJob.id}</span></h3><p>Current state and persisted execution attempts</p></div>
              <button className="icon-button" onClick={() => setSelectedJob(null)} aria-label="Close job details"><X size={17} /></button>
            </div>
            <div className="detail-grid">
              <Detail label="Task type" value={String(selectedJob.payload.task_type ?? "unknown")} />
              <Detail label="Queue" value={selectedJob.queue_name} />
              <Detail label="Priority" value={selectedJob.priority} />
              <Detail label="Available" value={formatDate(selectedJob.available_at)} />
              <Detail label="Created" value={formatDate(selectedJob.created_at)} />
              <Detail label="Updated" value={formatDate(selectedJob.updated_at)} />
            </div>
            <pre className="json-block">{JSON.stringify({ payload: selectedJob.payload, result: selectedJob.result }, null, 2)}</pre>
            <h4 className="subheading">Execution attempts</h4>
            {attempts?.items.length ? <TableFrame>
              <thead><tr><th>Attempt</th><th>Status</th><th>Worker</th><th>Started</th><th>Error</th></tr></thead>
              <tbody>{attempts.items.map((attempt) => <tr key={attempt.id}>
                <td>#{attempt.attempt_number}</td><td><StatusPill value={attempt.status} /></td>
                <td>{attempt.worker_id ?? "—"}</td><td className="muted-cell">{formatDate(attempt.started_at)}</td>
                <td className="error-cell">{attempt.error_message ?? "—"}</td>
              </tr>)}</tbody>
            </TableFrame> : <p className="muted-copy">{attempts ? "No attempts recorded." : "Loading execution history…"}</p>}
          </section>
        )}
      </>
    );
  }

  function renderQueues() {
    const activeJobs = queues?.items.reduce(
      (sum, queue) => sum + (queue.jobs_by_status.running ?? 0),
      0,
    ) ?? 0;
    return (
      <>
        {error && <RequestError message={error} onRetry={refresh} />}
        <div className="metric-grid metric-grid-three">
          <MetricCard label="Known queues" value={queues?.total ?? "—"} detail="Queues with persisted jobs" icon={Boxes} accent />
          <MetricCard label="Running jobs" value={activeJobs} detail="From the queue status response" icon={Activity} />
          <MetricCard label="Statuses tracked" value={new Set((queues?.items ?? []).flatMap((q) => Object.keys(q.jobs_by_status))).size} detail="States currently present" icon={Gauge} />
        </div>
        <section className="panel">
          <div className="panel-heading"><div><h3>Queue inventory</h3><p>Counts returned directly by the queue API</p></div></div>
          {queues?.items.length ? <TableFrame>
            <thead><tr><th>Queue</th><th>Queued</th><th>Running</th><th>Succeeded</th><th>Failed</th><th>Total</th><th /></tr></thead>
            <tbody>{queues.items.map((queue) => {
              const counts = queue.jobs_by_status;
              const total = Object.values(counts).reduce((sum, value) => sum + value, 0);
              return <tr key={queue.name} onClick={() => void selectQueue(queue)}>
                <td><span className="queue-name"><Boxes size={15} />{queue.name}</span></td>
                <td>{counts.queued ?? 0}</td><td>{counts.running ?? 0}</td><td>{counts.succeeded ?? 0}</td><td>{counts.failed ?? 0}</td>
                <td><strong>{total}</strong></td><td><button className="text-button" onClick={(event) => { event.stopPropagation(); void selectQueue(queue); }}>Details <ChevronRight size={14} /></button></td>
              </tr>;
            })}</tbody>
          </TableFrame> : requestState === "loading" ? <LoadingState /> : <EmptyState icon={Boxes} title="No queues yet" description="Queue status is derived from recorded tenant jobs." />}
        </section>
        {selectedQueue && <section className="panel detail-panel">
          <div className="panel-heading"><div><h3>{selectedQueue.name} queue</h3><p>Live per-queue response from /api/v1/queues/{selectedQueue.name}</p></div><button className="icon-button" onClick={() => setSelectedQueue(null)} aria-label="Close queue details"><X size={17} /></button></div>
          <div className="queue-detail-chips">{Object.entries(selectedQueue.jobs_by_status).map(([status, count]) => <div key={status}><StatusPill value={status} /><strong>{count}</strong></div>)}</div>
        </section>}
      </>
    );
  }

  function renderWorkers() {
    return (
      <>
        {error && <RequestError message={error} onRetry={refresh} />}
        <div className="metric-grid metric-grid-three">
          <MetricCard label="Active workers" value={workers?.total ?? "—"} detail="Distinct workers with running jobs" icon={Server} accent />
          <MetricCard label="Jobs in execution" value={workers?.items.reduce((sum, worker) => sum + worker.active_jobs, 0) ?? "—"} detail="Active jobs reported per worker" icon={Activity} />
          <MetricCard label="Lease visibility" value="Live" detail="Derived from currently locked jobs" icon={LockKeyhole} />
        </div>
        <section className="panel">
          <div className="panel-heading"><div><h3>Active workers</h3><p>Worker IDs are reported while their jobs are running</p></div><button className="button button-secondary" onClick={refresh}><RefreshCw size={15} /> Refresh</button></div>
          {workers?.items.length ? <TableFrame>
            <thead><tr><th>Worker</th><th>Active jobs</th><th>First current lease</th><th>State</th></tr></thead>
            <tbody>{workers.items.map((worker) => <tr key={worker.worker_id}>
              <td><span className="worker-name"><span className="worker-avatar"><Server size={15} /></span><span><strong>{worker.worker_id}</strong><small>Tenant worker process</small></span></span></td>
              <td><span className="count-pill">{worker.active_jobs}</span></td><td className="muted-cell">{formatDate(worker.first_job_locked_at)}</td><td><StatusPill value="running" /></td>
            </tr>)}</tbody>
          </TableFrame> : requestState === "loading" ? <LoadingState /> : <EmptyState icon={Server} title="No active workers" description="Workers appear when they are executing jobs for this tenant." />}
        </section>
        <p className="footnote"><CircleHelp size={14} /> The API reports active workers through running job leases; idle worker heartbeats are not exposed by this endpoint.</p>
      </>
    );
  }

  function renderDlq() {
    return (
      <>
        {error && <RequestError message={error} onRetry={refresh} />}
        <div className="recovery-callout"><ShieldAlert size={18} /><div><strong>Replay creates a new job</strong><span>Original failed job history remains unchanged.</span></div></div>
        <section className="panel">
          <div className="panel-heading"><div><h3>Failed jobs</h3><p>{deadLetters ? `${deadLetters.total} job${deadLetters.total === 1 ? "" : "s"} in the dead-letter queue` : "Loading failed jobs"}</p></div><button className="button button-secondary" onClick={refresh}><RefreshCw size={15} /> Refresh</button></div>
          {deadLetters?.items.length ? <TableFrame>
            <thead><tr><th>Job / task</th><th>Queue</th><th>Priority</th><th>Last updated</th><th>Action</th></tr></thead>
            <tbody>{deadLetters.items.map((job) => <tr key={job.id}>
              <td><span className="job-id">{job.id.slice(0, 8)}</span><span className="table-sub">{String(job.payload.task_type ?? "unknown task")}</span></td>
              <td><span className="queue-chip">{job.queue_name}</span></td><td className="capitalize">{job.priority}</td>
              <td className="muted-cell">{formatDate(job.updated_at)}</td>
              <td><button className="button button-secondary button-small" disabled={busyAction === job.id} onClick={() => void replayJob(job)}><RotateCcw size={14} /> Replay</button></td>
            </tr>)}</tbody>
          </TableFrame> : requestState === "loading" ? <LoadingState /> : <EmptyState icon={ShieldCheck} title="Dead-letter queue is clear" description="Failed tenant jobs will appear here when retry attempts are exhausted." />}
          <div className="pagination"><span>{deadLetters ? `Showing ${deadLetters.items.length} of ${deadLetters.total}` : "—"}</span><div>
            <button className="icon-button" disabled={!deadLetters || deadLetters.offset === 0} onClick={() => setOffset(Math.max(0, offset - 50))} aria-label="Previous page"><ChevronLeft size={17} /></button>
            <button className="icon-button" disabled={!deadLetters || deadLetters.offset + deadLetters.items.length >= deadLetters.total} onClick={() => setOffset(offset + 50)} aria-label="Next page"><ChevronRight size={17} /></button>
          </div></div>
        </section>
      </>
    );
  }

  function renderScheduler() {
    return (
      <>
        {error && <RequestError message={error} onRetry={refresh} />}
        <div className="scheduler-callout"><Clock3 size={18} /><div><strong>Recurring jobs, on schedule.</strong><span>Schedules use the timezone configured on each record.</span></div><code>cron · timezone-aware</code></div>
        <section className="panel">
          <div className="panel-heading"><div><h3>Recurring schedules</h3><p>{schedules ? `${schedules.total} total schedules` : "Loading schedules"}</p></div><button className="button button-primary" onClick={() => setShowScheduleForm(true)}><Plus size={16} /> New schedule</button></div>
          {schedules?.items.length ? <TableFrame>
            <thead><tr><th>Name / task</th><th>Queue</th><th>Expression</th><th>Next run</th><th>State</th><th /></tr></thead>
            <tbody>{schedules.items.map((schedule) => <tr key={schedule.id}>
              <td><strong>{schedule.name}</strong><span className="table-sub">{String(schedule.payload.task_type ?? "unknown task")}</span></td>
              <td><span className="queue-chip">{schedule.queue_name}</span></td>
              <td><code className="cron-code">{schedule.cron_expression}</code><span className="table-sub">{schedule.timezone}</span></td>
              <td className="muted-cell">{formatDate(schedule.next_run_at)}</td><td><StatusPill value={schedule.enabled ? "enabled" : "disabled"} /></td>
              <td>{schedule.enabled && <button className="icon-button danger-hover" title="Disable schedule" aria-label={`Disable ${schedule.name}`} disabled={busyAction === schedule.id} onClick={() => void cancelSchedule(schedule)}><Trash2 size={15} /></button>}</td>
            </tr>)}</tbody>
          </TableFrame> : requestState === "loading" ? <LoadingState /> : <EmptyState icon={TimerReset} title="No recurring schedules" description="Create a schedule to enqueue recurring work." />}
        </section>
      </>
    );
  }

  function renderAnalytics() {
    const finiteValues = (metrics ?? []).filter((sample) => Number.isFinite(sample.value));
    const topSamples = finiteValues.slice(0, 80);
    return (
      <>
        {error && <RequestError message={error} onRetry={refresh} />}
        <div className="analytics-callout"><Activity size={18} /><div><strong>Metrics from the live Prometheus endpoint</strong><span>Values below are parsed from the API exposition response; no dashboard-side counters are synthesized.</span></div><button className="button button-secondary button-small" onClick={refresh}><RefreshCw size={14} /> Refresh metrics</button></div>
        <div className="metric-grid metric-grid-three">
          <MetricCard label="Metric samples" value={metrics?.length ?? "—"} detail="Numeric samples returned by /api/v1/metrics" icon={BarChart3} accent />
          <MetricCard label="Metric families" value={metrics ? metricFamilies : "—"} detail="Distinct names in the exposition" icon={Database} />
          <MetricCard label="Finite samples" value={finiteValues.length} detail="Finite values available for display" icon={Gauge} />
        </div>
        <section className="panel">
          <div className="panel-heading"><div><h3>Prometheus samples</h3><p>{metrics ? `Showing ${topSamples.length} of ${metrics.length} parsed samples` : "No metric response loaded"}</p></div><span className="source-tag"><span className="source-dot" /> LIVE API</span></div>
          {topSamples.length ? <TableFrame>
            <thead><tr><th>Metric</th><th>Type</th><th>Labels</th><th className="number-cell">Value</th><th>Signal</th></tr></thead>
            <tbody>{topSamples.map((sample, index) => {
              const max = Math.max(1, ...finiteValues.slice(0, 80).map((item) => Math.abs(item.value)));
              const width = Math.min(100, Math.abs(sample.value) / max * 100);
              return <tr key={`${sample.name}-${sample.labels}-${index}`}>
                <td><code className="metric-name">{sample.name}</code></td><td><span className="type-tag">{sample.type}</span></td>
                <td><code className="metric-label">{sample.labels || "—"}</code></td><td className="number-cell">{formatNumber(sample.value)}</td>
                <td><div className="metric-track"><span style={{ width: `${width}%` }} /></div></td>
              </tr>;
            })}</tbody>
          </TableFrame> : requestState === "loading" ? <LoadingState /> : <EmptyState icon={BarChart3} title="No metric samples returned" description="The Prometheus endpoint returned no parseable numeric samples." />}
        </section>
        <p className="footnote"><CircleHelp size={14} /> The API currently exposes Prometheus data. Tenant-level time-series history requires a metrics backend such as Prometheus.</p>
      </>
    );
  }

  function renderContent() {
    if (!connected) return null;
    if (requestState === "error" && !error) return <RequestError message="Unable to load this view." onRetry={refresh} />;
    switch (section) {
      case "overview": return renderOverview();
      case "jobs": return renderJobs();
      case "queues": return renderQueues();
      case "workers": return renderWorkers();
      case "dlq": return renderDlq();
      case "scheduler": return renderScheduler();
      case "analytics": return renderAnalytics();
    }
  }

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark"><Command size={19} strokeWidth={2.2} /></div>
          <div className="brand-name">taskflow<span>.</span><small>CONTROL PLANE</small></div>
        </div>
        <div className="tenant-switcher">
          <div className="tenant-icon">TF</div><div><strong>TaskFlow workspace</strong><small>API connection</small></div><ChevronDown size={15} />
        </div>
        <div className="nav-caption">WORKSPACE</div>
        <nav aria-label="Main navigation">
          {navigation.map(({ id, label, icon: Icon }) => (
            <button key={id} className={`nav-item ${section === id ? "nav-item-active" : ""}`} onClick={() => { setSection(id); setOffset(0); setError(""); setNotice(""); }}>
              <Icon size={17} strokeWidth={1.8} /><span>{label}</span>
              {id === "dlq" && deadLetters && deadLetters.total > 0 && <span className="nav-count">{deadLetters.total}</span>}
            </button>
          ))}
        </nav>
        <div className="sidebar-spacer" />
        <div className="sidebar-status">
          <div className="sidebar-status-top"><span className={`health-orb ${connected && health?.status === "ready" ? "health-online" : ""}`} /><span>{connected ? health?.status === "ready" ? "API connected" : "API connection" : "Not connected"}</span><span className="status-pulse" /></div>
          <div className="sidebar-status-caption">{connected ? "Authenticated session" : "Add an API key to begin"}</div>
        </div>
        <div className="sidebar-footer"><span>TaskFlow</span><span>v0.1.0</span></div>
      </aside>

      <main className="main-area">
        <header className="topbar">
          <div className="breadcrumbs"><span>TaskFlow</span><ChevronRight size={13} /><strong>{meta.title}</strong></div>
          <div className="topbar-actions">
            <div className="api-indicator"><span className={`health-orb ${connected ? "health-online" : ""}`} />{connected ? "Connected" : "Disconnected"}</div>
            <span className="topbar-divider" />
            {connected ? <button className="icon-button topbar-icon" onClick={disconnect} title="Disconnect API key" aria-label="Disconnect API key"><LogOut size={17} /></button> : <div className="topbar-lock"><KeyRound size={15} /> Key required</div>}
            <div className="user-avatar">OP</div>
          </div>
        </header>

        <div className="page-content">
          <SectionHeading eyebrow={meta.eyebrow} title={meta.title} description={meta.description}
            action={connected && <button className="button button-secondary" onClick={refresh} disabled={requestState === "loading"}><RefreshCw size={15} className={requestState === "loading" ? "spin" : ""} /> Refresh</button>}
          />

          {!connected ? (
            <section className="connect-card">
              <div className="connect-illustration"><Fingerprint size={31} /><span className="connect-orbit orbit-one" /><span className="connect-orbit orbit-two" /></div>
              <div className="eyebrow">SECURE API SESSION</div>
              <h2>Connect to your TaskFlow API</h2>
              <p>Enter an API key with viewer access to load your tenant-scoped jobs, queues, workers, and metrics.</p>
              <form className="connect-form" onSubmit={(event) => void connect(event)}>
                <label htmlFor="api-key">API key</label>
                <div className="input-with-icon"><KeyRound size={16} /><input id="api-key" type="password" autoComplete="current-password" placeholder="tf_live_…" value={keyInput} onChange={(event) => setKeyInput(event.target.value)} required /></div>
                <button className="button button-primary connect-button" type="submit"><LockKeyhole size={15} /> Connect securely <ArrowUpRight size={15} /></button>
              </form>
              <div className="connect-security"><ShieldCheck size={14} /> Stored in this tab only; cleared when you disconnect.</div>
              <div className="connect-help">Local development uses the Vite proxy to <code>http://127.0.0.1:8000</code>. Set <code>VITE_API_BASE_URL</code> for a separately hosted API.</div>
            </section>
          ) : (
            <>
              {notice && <div className="notice-banner" role="status"><Check size={16} /><span>{notice}</span><button aria-label="Dismiss notification" onClick={() => setNotice("")}><X size={15} /></button></div>}
              {requestState === "loading" && section !== "overview" && !error && <div className="loading-strip"><LoaderCircle size={15} className="spin" /> Syncing live API data</div>}
              {renderContent()}
            </>
          )}
        </div>
      </main>

      {showJobForm && <Modal title="Submit a job" description="Create a new tenant job through the authenticated API." onClose={() => setShowJobForm(false)}>
        <form className="modal-form" onSubmit={(event) => void createJob(event)}>
          <label>Task type<input value={jobType} onChange={(event) => setJobType(event.target.value)} placeholder="e.g. send_email" required /></label>
          <label>Queue name<input value={jobQueue} onChange={(event) => setJobQueue(event.target.value)} required /></label>
          {error && <p className="form-error">{error}</p>}
          <div className="modal-actions"><button type="button" className="button button-secondary" onClick={() => setShowJobForm(false)}>Cancel</button><button className="button button-primary" disabled={busyAction === "create-job"}>{busyAction === "create-job" ? <LoaderCircle size={15} className="spin" /> : <Plus size={15} />} Submit job</button></div>
        </form>
      </Modal>}
      {showScheduleForm && <Modal title="Create recurring schedule" description="The scheduler validates cron and timezone values." onClose={() => setShowScheduleForm(false)}>
        <form className="modal-form" onSubmit={(event) => void createSchedule(event)}>
          <label>Schedule name<input value={scheduleName} onChange={(event) => setScheduleName(event.target.value)} required /></label>
          <div className="form-row"><label>Queue<input value={scheduleQueue} onChange={(event) => setScheduleQueue(event.target.value)} required /></label><label>Task type<input value={scheduleTaskType} onChange={(event) => setScheduleTaskType(event.target.value)} required /></label></div>
          <div className="form-row"><label>Cron expression<input value={scheduleCron} onChange={(event) => setScheduleCron(event.target.value)} required /></label><label>Timezone<input value={scheduleTimezone} onChange={(event) => setScheduleTimezone(event.target.value)} required /></label></div>
          {error && <p className="form-error">{error}</p>}
          <div className="modal-actions"><button type="button" className="button button-secondary" onClick={() => setShowScheduleForm(false)}>Cancel</button><button className="button button-primary" disabled={busyAction === "create-schedule"}>{busyAction === "create-schedule" ? <LoaderCircle size={15} className="spin" /> : <Plus size={15} />} Create schedule</button></div>
        </form>
      </Modal>}
    </div>
  );
}

function Detail({ label, value }: { label: string; value: string }) {
  return <div className="detail-item"><span>{label}</span><strong>{value}</strong></div>;
}

function LoadingState() {
  return <div className="loading-state"><LoaderCircle size={19} className="spin" /><span>Loading live data…</span></div>;
}

function Modal({
  title,
  description,
  onClose,
  children,
}: {
  title: string;
  description: string;
  onClose: () => void;
  children: React.ReactNode;
}) {
  return (
    <div className="modal-backdrop" role="presentation" onMouseDown={(event) => {
      if (event.target === event.currentTarget) onClose();
    }}>
      <section className="modal-card" role="dialog" aria-modal="true" aria-labelledby="modal-title">
        <div className="modal-heading"><div><h2 id="modal-title">{title}</h2><p>{description}</p></div><button className="icon-button" onClick={onClose} aria-label="Close dialog"><X size={17} /></button></div>
        {children}
      </section>
    </div>
  );
}
