import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";

const job = {
  id: "12345678-1234-1234-1234-123456789012",
  queue_name: "email",
  status: "queued",
  priority: "normal",
  payload: { task_type: "send_email" },
  result: null,
  available_at: "2026-12-16T02:00:00Z",
  created_at: "2026-12-16T01:00:00Z",
  updated_at: "2026-12-16T01:00:00Z",
};

const failedJob = { ...job, id: "87654321-4321-4321-4321-210987654321", status: "failed" };

function page<T>(items: T[]) {
  return { items, total: items.length, limit: 50, offset: 0 };
}

describe("dashboard API integration", () => {
  beforeEach(() => {
    sessionStorage.clear();
  });

  it("loads each dashboard view from its corresponding authenticated API endpoint", async () => {
    const user = userEvent.setup();
    const paths: string[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input);
      paths.push(path);
      expect(new Headers(init?.headers).get("X-API-Key")).toBe("tf_live_viewer_key");

      if (path === "/api/v1/health/ready") {
        return Response.json({ status: "ready" });
      }
      if (path === "/api/v1/jobs/12345678-1234-1234-1234-123456789012/attempts?limit=50&offset=0") {
        return Response.json(page([{
          id: "attempt-1",
          attempt_number: 1,
          status: "succeeded",
          worker_id: "worker-a",
          started_at: "2026-12-16T01:01:00Z",
          finished_at: "2026-12-16T01:02:00Z",
          error_message: null,
          result: { sent: true },
        }]));
      }
      if (path === "/api/v1/jobs/12345678-1234-1234-1234-123456789012") {
        return Response.json(job);
      }
      if (path.startsWith("/api/v1/jobs?")) return Response.json(page([job]));
      if (path === "/api/v1/queues/email") {
        return Response.json({ name: "email", jobs_by_status: { queued: 1 } });
      }
      if (path.startsWith("/api/v1/queues?")) {
        return Response.json(page([{ name: "email", jobs_by_status: { queued: 1 } }]));
      }
      if (path.startsWith("/api/v1/workers?")) {
        return Response.json(page([{
          worker_id: "worker-a",
          first_job_locked_at: "2026-12-16T01:00:00Z",
          active_jobs: 1,
        }]));
      }
      if (path.startsWith("/api/v1/dlq?")) return Response.json(page([failedJob]));
      if (path.startsWith("/api/v1/scheduler/schedules?")) {
        return Response.json(page([{
          id: "schedule-1",
          name: "hourly-report",
          queue_name: "reports",
          cron_expression: "0 * * * *",
          timezone: "UTC",
          payload: { task_type: "build_report" },
          enabled: true,
          next_run_at: "2026-12-16T03:00:00Z",
          last_run_at: null,
          created_at: "2026-12-16T01:00:00Z",
        }]));
      }
      if (path === "/api/v1/metrics") {
        return new Response(
          "# TYPE taskflow_jobs_total counter\ntaskflow_jobs_total{status=\"succeeded\"} 7",
          { status: 200 },
        );
      }
      throw new Error(`Unexpected API request: ${path}`);
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<App />);
    await user.type(screen.getByLabelText("API key"), "tf_live_viewer_key");
    await user.click(screen.getByRole("button", { name: /connect securely/i }));
    expect(await screen.findByText("All systems operational")).toBeInTheDocument();
    expect(screen.getByText("12345678")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Jobs" }));
    await user.click(screen.getByRole("button", { name: "12345678 send_email" }));
    expect(await screen.findByText("Execution attempts")).toBeInTheDocument();
    expect(screen.getByText("worker-a")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Queues" }));
    await user.click(await screen.findByRole("button", { name: /details/i }));
    expect(await screen.findByText(/Live per-queue response from/)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Workers" }));
    expect(await screen.findByRole("heading", { level: 3, name: "Active workers" })).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Dead letters/ }));
    expect(await screen.findByRole("heading", { level: 1, name: "Dead-letter queue" })).toBeInTheDocument();
    expect(screen.getByText("87654321")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Scheduler" }));
    expect(await screen.findByText("hourly-report")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Analytics" }));
    expect(await screen.findByText("taskflow_jobs_total")).toBeInTheDocument();
    expect(screen.getByText("7")).toBeInTheDocument();

    await waitFor(() => {
      expect(paths).toEqual(expect.arrayContaining([
        "/api/v1/health/ready",
        "/api/v1/jobs?limit=50&offset=0",
        "/api/v1/jobs/12345678-1234-1234-1234-123456789012",
        "/api/v1/jobs/12345678-1234-1234-1234-123456789012/attempts?limit=50&offset=0",
        "/api/v1/queues?limit=100&offset=0",
        "/api/v1/queues/email",
        "/api/v1/workers?limit=100&offset=0",
        "/api/v1/dlq?limit=50&offset=0",
        "/api/v1/scheduler/schedules?limit=100&offset=0",
        "/api/v1/metrics",
      ]));
    });
  });
});
