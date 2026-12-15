import { afterEach, describe, expect, it, vi } from "vitest";
import { apiJson, apiText, endpoints, parsePrometheus, type Page, type Job } from "./api";

describe("TaskFlow API integration contract", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("uses the versioned backend paths and authenticates each request", async () => {
    const paths: string[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      paths.push(String(input));
      expect(new Headers(init?.headers).get("X-API-Key")).toBe("tf_live_test_key");
      return new Response(
        JSON.stringify({ items: [], total: 0, limit: 50, offset: 0 }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    });
    vi.stubGlobal("fetch", fetchMock);

    await Promise.all([
      apiJson<{ status: string }>(endpoints.health, "tf_live_test_key"),
      apiJson<Page<Job>>(endpoints.jobs, "tf_live_test_key"),
      apiJson<Page<unknown>>(endpoints.queues, "tf_live_test_key"),
      apiJson<Page<unknown>>(endpoints.workers, "tf_live_test_key"),
      apiJson<Page<Job>>(endpoints.dlq, "tf_live_test_key"),
      apiJson<Page<unknown>>(endpoints.schedules, "tf_live_test_key"),
    ]);

    expect(paths).toEqual(
      expect.arrayContaining([
        "/api/v1/health/ready",
        "/api/v1/jobs",
        "/api/v1/queues",
        "/api/v1/workers",
        "/api/v1/dlq",
        "/api/v1/scheduler/schedules",
      ]),
    );
    expect(paths).toHaveLength(6);
  });

  it("reads actual Prometheus exposition and preserves metric types and labels", async () => {
    const exposition = [
      "# HELP taskflow_jobs_total Completed jobs",
      "# TYPE taskflow_jobs_total counter",
      'taskflow_jobs_total{status="succeeded"} 12',
    ].join("\n");
    const fetchMock = vi.fn(async () => new Response(exposition, { status: 200 }));
    vi.stubGlobal("fetch", fetchMock);

    const text = await apiText(endpoints.metrics, "tf_live_test_key");
    expect(fetchMock).toHaveBeenCalledWith(
      "/api/v1/metrics",
      expect.objectContaining({
        headers: { "X-API-Key": "tf_live_test_key" },
      }),
    );
    expect(parsePrometheus(text)).toEqual([
      {
        name: "taskflow_jobs_total",
        labels: '{status="succeeded"}',
        value: 12,
        type: "counter",
      },
    ]);
  });

  it("surfaces API errors instead of turning them into empty data", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ detail: "Not authenticated" }), { status: 401 })),
    );

    await expect(apiJson(endpoints.jobs, "bad-key")).rejects.toMatchObject({
      message: "Not authenticated",
      status: 401,
    });
  });
});
