import { expect, test } from "@playwright/test";
import { fulfillJson, installDashboardApi, testApiKey } from "./support";

test("rejects an invalid key, accepts a valid key, and clears it on disconnect", async ({
  page,
}) => {
  await installDashboardApi(page, async (request, route) => {
    if (request.headers()["x-api-key"] === "tf_live_invalid_key") {
      await fulfillJson(route, { detail: "Invalid or expired API key" }, 401);
      return true;
    }
    return false;
  });

  await page.goto("/");
  await page.getByLabel("API key").fill("tf_live_invalid_key");
  await page.getByRole("button", { name: /connect securely/i }).click();
  await expect(page.getByText(/Invalid or expired API key/)).toBeVisible();
  await page.getByRole("button", { name: "Disconnect API key" }).click();
  await expect(page.getByLabel("API key")).toBeVisible();

  await page.getByLabel("API key").fill(testApiKey);
  await page.getByRole("button", { name: /connect securely/i }).click();
  await expect(page.getByText("All systems operational")).toBeVisible();
  await expect
    .poll(() => page.evaluate(() => sessionStorage.getItem("taskflow-api-key")))
    .toBe(testApiKey);

  await page.getByRole("button", { name: "Disconnect API key" }).click();
  await expect
    .poll(() => page.evaluate(() => sessionStorage.getItem("taskflow-api-key")))
    .toBeNull();
});
