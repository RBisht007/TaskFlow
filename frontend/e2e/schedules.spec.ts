import { expect, test } from "@playwright/test";
import {
  connectDashboard,
  fulfillJson,
  installDashboardApi,
  pageOf,
  testApiKey,
} from "./support";

test("creates a recurring schedule and displays the persisted schedule response", async ({
  page,
}) => {
  let schedules: Array<{
    id: string;
    name: string;
    queue_name: string;
    cron_expression: string;
    timezone: string;
    payload: { task_type: string };
    enabled: boolean;
    next_run_at: string;
    last_run_at: null;
    created_at: string;
  }> = [];

  await installDashboardApi(page, async (request, route) => {
    const url = new URL(request.url());
    if (url.pathname === "/api/v1/scheduler/schedules" && request.method() === "POST") {
      expect(request.headers()["x-api-key"]).toBe(testApiKey);
      const body = JSON.parse(request.postData() ?? "{}") as {
        name: string;
        queue_name: string;
        cron_expression: string;
        timezone: string;
        payload: { task_type: string };
      };
      schedules = [{
        id: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        ...body,
        enabled: true,
        next_run_at: "2026-12-17T09:00:00Z",
        last_run_at: null,
        created_at: "2026-12-16T00:00:00Z",
      }];
      await fulfillJson(route, schedules[0], 201);
      return true;
    }
    if (url.pathname === "/api/v1/scheduler/schedules" && request.method() === "GET") {
      await fulfillJson(route, pageOf(schedules));
      return true;
    }
    return false;
  });

  await connectDashboard(page);
  await page.getByRole("button", { name: "Scheduler" }).click();
  await page.getByRole("button", { name: "New schedule" }).click();
  await page.getByLabel("Schedule name").fill("daily-invoice-run");
  await page.getByLabel("Queue").fill("billing");
  await page.getByLabel("Task type").fill("send_invoice");
  await page.getByLabel("Cron expression").fill("0 9 * * 1-5");
  await page.getByLabel("Timezone").fill("UTC");
  await page.getByRole("dialog").getByRole("button", { name: "Create schedule" }).click();

  await expect(page.getByText('Schedule "daily-invoice-run" created.')).toBeVisible();
  await expect(page.getByText("daily-invoice-run", { exact: true })).toBeVisible();
  await expect(page.getByText("send_invoice")).toBeVisible();
});
