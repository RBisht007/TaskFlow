import { expect, test } from "@playwright/test";
import {
  connectDashboard,
  fulfillJson,
  installDashboardApi,
  pageOf,
  testApiKey,
} from "./support";

test("submits a job and reads the created record from the jobs view", async ({ page }) => {
  let createdJob:
    | {
        id: string;
        queue_name: string;
        status: string;
        priority: string;
        payload: { task_type: string };
        result: null;
        available_at: string;
        created_at: string;
        updated_at: string;
      }
    | undefined;

  await installDashboardApi(page, async (request, route) => {
    const url = new URL(request.url());
    if (url.pathname === "/api/v1/jobs" && request.method() === "POST") {
      expect(request.headers()["x-api-key"]).toBe(testApiKey);
      const body = JSON.parse(request.postData() ?? "{}") as {
        queue_name: string;
        payload: { task_type: string };
      };
      createdJob = {
        id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        queue_name: body.queue_name,
        status: "queued",
        priority: "normal",
        payload: body.payload,
        result: null,
        available_at: "2026-12-16T00:00:00Z",
        created_at: "2026-12-16T00:00:00Z",
        updated_at: "2026-12-16T00:00:00Z",
      };
      await fulfillJson(route, createdJob, 202);
      return true;
    }
    if (url.pathname === "/api/v1/jobs" && request.method() === "GET") {
      await fulfillJson(route, pageOf(createdJob ? [createdJob] : []));
      return true;
    }
    return false;
  });

  await connectDashboard(page);
  await page.getByRole("button", { name: "Jobs" }).click();
  await page.getByRole("button", { name: "Submit job" }).click();
  await page.getByLabel("Task type").fill("send_invoice");
  await page.getByLabel("Queue name").fill("billing");
  await page.getByRole("dialog").getByRole("button", { name: "Submit job" }).click();

  await expect(page.getByText(/submitted\./)).toBeVisible();
  await expect(page.getByRole("button", { name: "aaaaaaaa send_invoice" })).toBeVisible();
  await expect(page.getByText("send_invoice")).toBeVisible();
});
