export const API_ROOT = "/api/v1";

export type Page<T> = {
  items: T[];
  total: number;
  limit: number;
  offset: number;
};

export type Job = {
  id: string;
  queue_name: string;
  status: string;
  priority: string;
  payload: Record<string, unknown>;
  result: Record<string, unknown> | null;
  available_at: string;
  created_at: string;
  updated_at: string;
};

export type JobAttempt = {
  id: string;
  attempt_number: number;
  status: string;
  worker_id: string | null;
  started_at: string;
  finished_at: string | null;
  error_message: string | null;
  result: Record<string, unknown> | null;
};

export type Queue = {
  name: string;
  jobs_by_status: Record<string, number>;
};

export type Worker = {
  worker_id: string;
  first_job_locked_at: string;
  active_jobs: number;
};

export type Schedule = {
  id: string;
  name: string;
  queue_name: string;
  cron_expression: string;
  timezone: string;
  payload: Record<string, unknown>;
  enabled: boolean;
  next_run_at: string;
  last_run_at: string | null;
  created_at: string;
};

export type PrometheusSample = {
  name: string;
  labels: string;
  value: number;
  type: string;
};

export type Health = { status: string };

export class ApiError extends Error {
  readonly status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

const apiBase = (import.meta.env.VITE_API_BASE_URL ?? "").replace(/\/$/, "");

export async function apiJson<T>(
  path: string,
  apiKey: string,
  init: RequestInit = {},
): Promise<T> {
  const headers = new Headers(init.headers);
  headers.set("X-API-Key", apiKey);
  if (init.body !== undefined) headers.set("Content-Type", "application/json");

  const response = await fetch(`${apiBase}${API_ROOT}${path}`, {
    ...init,
    headers,
  });
  if (!response.ok) {
    const body = await response.text();
    let message = body;
    try {
      const parsed: unknown = JSON.parse(body);
      if (
        typeof parsed === "object" &&
        parsed !== null &&
        "detail" in parsed &&
        typeof parsed.detail === "string"
      ) {
        message = parsed.detail;
      }
    } catch {
      // Keep the response body as the error message when it is not JSON.
    }
    throw new ApiError(message || response.statusText, response.status);
  }
  return response.json() as Promise<T>;
}

export async function apiText(path: string, apiKey: string): Promise<string> {
  const response = await fetch(`${apiBase}${API_ROOT}${path}`, {
    headers: { "X-API-Key": apiKey },
  });
  if (!response.ok) {
    const body = await response.text();
    throw new ApiError(body || response.statusText, response.status);
  }
  return response.text();
}

export function parsePrometheus(text: string): PrometheusSample[] {
  const types = new Map<string, string>();
  const samples: PrometheusSample[] = [];
  const samplePattern =
    /^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?\s+([-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?|NaN|\+Inf|-Inf)(?:\s+\d+)?$/;

  for (const line of text.split(/\r?\n/)) {
    const typeMatch = /^#\s*TYPE\s+(\S+)\s+(\S+)/.exec(line);
    if (typeMatch) {
      types.set(typeMatch[1], typeMatch[2]);
      continue;
    }
    const match = samplePattern.exec(line.trim());
    if (!match) continue;
    const rawValue = match[3];
    const value =
      rawValue === "+Inf"
        ? Number.POSITIVE_INFINITY
        : rawValue === "-Inf"
          ? Number.NEGATIVE_INFINITY
          : rawValue === "NaN"
            ? Number.NaN
            : Number(rawValue);
    samples.push({
      name: match[1],
      labels: match[2] ?? "",
      value,
      type: types.get(match[1]) ?? "untyped",
    });
  }
  return samples;
}

export const endpoints = {
  health: "/health/ready",
  jobs: "/jobs",
  queues: "/queues",
  workers: "/workers",
  dlq: "/dlq",
  schedules: "/scheduler/schedules",
  metrics: "/metrics",
} as const;
