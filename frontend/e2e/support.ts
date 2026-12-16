import { expect, type Page, type Request, type Route } from "@playwright/test";

export const testApiKey = "tf_live_browser_test_key";

type Override = (request: Request, route: Route) => Promise<boolean>;

export function pageOf<T>(items: T[]) {
  return { items, total: items.length, limit: 50, offset: 0 };
}

export async function installDashboardApi(page: Page, override?: Override): Promise<void> {
  await page.route("**/api/v1/**", async (route) => {
    if (override && await override(route.request(), route)) return;

    const pathname = new URL(route.request().url()).pathname;
    if (pathname === "/api/v1/health/ready") {
      await route.fulfill({ json: { status: "ready" } });
    } else if (pathname.startsWith("/api/v1/jobs")) {
      await route.fulfill({ json: pageOf([]) });
    } else if (pathname.startsWith("/api/v1/queues")) {
      await route.fulfill({ json: pageOf([]) });
    } else if (pathname.startsWith("/api/v1/workers")) {
      await route.fulfill({ json: pageOf([]) });
    } else if (pathname.startsWith("/api/v1/dlq")) {
      await route.fulfill({ json: pageOf([]) });
    } else if (pathname.startsWith("/api/v1/scheduler/schedules")) {
      await route.fulfill({ json: pageOf([]) });
    } else if (pathname === "/api/v1/metrics") {
      await route.fulfill({ contentType: "text/plain", body: "" });
    } else {
      await route.fulfill({ status: 404, json: { detail: "Not found" } });
    }
  });
}

export async function connectDashboard(page: Page): Promise<void> {
  await page.goto("/");
  await page.getByLabel("API key").fill(testApiKey);
  await page.getByRole("button", { name: /connect securely/i }).click();
  await expect(page.getByText("All systems operational")).toBeVisible();
}

export async function fulfillJson(
  route: Route,
  body: unknown,
  status = 200,
): Promise<void> {
  await route.fulfill({
    status,
    contentType: "application/json",
    body: JSON.stringify(body),
  });
}
