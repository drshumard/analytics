import { expect, test } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

test("the phone sign-in form validates input, reveals passwords and submits with Enter", async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 568 });
  await page.goto("/?auth=signedout");
  const email = page.getByLabel("Email", { exact: true });
  const password = page.getByLabel("Password", { exact: true });
  await page.getByRole("button", { name: "Sign in", exact: true }).click();
  await expect(email).toBeFocused();
  await email.fill("viewer@example.test");
  await password.fill("example-password");
  await page.getByRole("button", { name: "Show password", exact: true }).click();
  await expect(password).toHaveAttribute("type", "text");
  await page.getByRole("button", { name: "Hide password", exact: true }).click();
  await expect(password).toHaveAttribute("type", "password");
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
  await password.press("Enter");
  await expect(page.getByRole("heading", { name: "Overview", exact: true })).toBeVisible();
});

test("the branded Google control opens the sample workspace", async ({ page }) => {
  await page.goto("/?auth=signedout");
  const google = page.getByRole("button", { name: /with Google/ });
  const mark = google.locator("img");
  await expect(mark).toBeVisible();
  await expect.poll(() => mark.evaluate(img => img.complete && img.naturalWidth > 0)).toBe(true);
  const audit = await new AxeBuilder({ page }).withTags(["wcag2a", "wcag2aa"]).analyze();
  expect(audit.violations).toEqual([]);
  await google.click();
  await expect(page.getByRole("heading", { name: "Overview", exact: true })).toBeVisible();
});

test("resetting a password preserves the email and reports mismatched confirmation", async ({ page }) => {
  await page.goto("/?auth=signedout");
  const email = "viewer@example.test";
  await page.getByLabel("Email", { exact: true }).fill(email);
  await page.getByRole("button", { name: "Forgot password?" }).click();
  const dialog = page.getByRole("dialog", { name: "Reset your password" });
  await expect(dialog.getByLabel("Email", { exact: true })).toHaveValue(email);
  await dialog.getByRole("button", { name: "Send reset link" }).click();
  await expect(page.getByText("Reset link sent to " + email + ".")).toBeVisible();
  await page.goto("/#type=recovery");
  await expect(page.getByRole("heading", { name: "Reset your password" })).toBeVisible();
  const confirmation = page.getByLabel("Confirm password", { exact: true });
  await page.getByLabel("New password", { exact: true }).fill("updated-password");
  await confirmation.fill("different-password");
  await page.getByRole("button", { name: "Save password" }).click();
  await expect(page.getByRole("alert")).toHaveText("Passwords don't match.");
  await confirmation.fill("updated-password");
  await page.getByRole("button", { name: "Save password" }).click();
  await expect(page.getByRole("heading", { name: "Overview", exact: true })).toBeVisible();
});
