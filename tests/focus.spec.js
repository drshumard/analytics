import { test, expect } from "@playwright/test";

test("calendar pointer actions leave no halo and key navigation outlines only the focused date", async ({ page }) => {
  await page.goto("/");
  const trigger = page.getByRole("button", { name: "Jump to date" });
  await trigger.click();
  const focusedDay = page.locator("[data-day]:focus");
  await expect(focusedDay).toHaveCount(1);
  const firstDay = await focusedDay.getAttribute("data-day");
  const initial = page.locator(`[data-day="${firstDay}"]`);
  await expect(initial).toHaveCSS("outline-style", "none");
  await expect(initial).toHaveCSS("box-shadow", "none");

  await page.keyboard.press("ArrowLeft");
  await expect(initial).not.toBeFocused();
  await expect(initial).toHaveCSS("outline-style", "none");
  await expect(focusedDay).toHaveCSS("outline-style", "solid");
  await expect(focusedDay).toHaveCSS("box-shadow", "none");
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await expect(trigger).toHaveCSS("outline-style", "solid");
  await page.keyboard.press("Tab");
  await expect(trigger).not.toBeFocused();
  await expect(trigger).toHaveCSS("outline-style", "none");
});

test("a pointer dismisses the card editor without a ring on its return button", async ({ page }) => {
  await page.goto("/");
  const trigger = page.getByRole("button", { name: "Edit cards", exact: true });
  await trigger.click();
  await page.getByRole("textbox", { name: "Search metrics" }).fill("rate");
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(trigger).toBeFocused();
  await expect(trigger).toHaveCSS("outline-style", "none");

  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog", { name: "Edit cards" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await expect(trigger).toHaveCSS("outline-style", "solid");
});

test("dismissing a searched comparison picker by pointer clears its trigger outline", async ({ page }) => {
  await page.goto("/?compare=variants");
  const trigger = page.getByRole("button", { name: /^Metrics/ });
  await trigger.click();
  const search = page.getByRole("searchbox", { name: "Search comparison metrics" });
  await search.pressSequentially("attendance");
  const backdrop = page.locator('[data-slot="dialog-overlay"]');
  await backdrop.click({ position: { x: 10, y: 10 } });
  await expect(trigger).toBeFocused();
  await expect(trigger).toHaveCSS("outline-style", "none");

  await trigger.press("Enter");
  await expect(search).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await expect(trigger).toHaveCSS("outline-style", "solid");
});
