import { randomUUID } from "node:crypto";
import AxeBuilder from "@axe-core/playwright";
import { expect, test } from "@playwright/test";

const profilePath = "/api/design-preview/profile";
const tourTitle = "Analytics";
const steps = ["Your day at a glance", "Compare variants", "Explore metric trends", "Ask a follow-up in Chat"];
const tour = page => page.getByRole("dialog", { name: tourTitle, exact: true });
const pause = page => page.getByRole("dialog", { name: "Show this tour later?", exact: true });
const account = () => "tour-" + randomUUID();
const visit = (page, id) => page.goto("/?role=viewer&sampleAccount=" + id);

async function savedPreference(request, id) {
  const response = await request.get(profilePath, {
    headers: { authorization: "Bearer local-design-preview-" + id + "-viewer" },
  });
  expect(response.ok()).toBe(true);
  return (await response.json()).user_metadata.whats_new_v4;
}

async function expectStep(page, index) {
  await expect(tour(page).getByRole("heading", { name: steps[index], exact: true })).toBeVisible();
}

async function expectWorkspace(page) {
  await expect(page.locator("#workspace-launch")).toBeHidden();
  await expect(page.getByRole("heading", { name: "Overview", exact: true })).toBeVisible();
  await expect(page.getByRole("dialog")).toHaveCount(0);
}

async function auditDialog(page) {
  // Check the displayed palette after Radix and the illustration finish fading in.
  await page.getByRole("dialog").evaluate(dialog =>
    Promise.allSettled(dialog.getAnimations({ subtree: true }).map(animation => animation.finished)));
  const audit = await new AxeBuilder({ page }).include('[role="dialog"]')
    .withTags(["wcag2a", "wcag2aa", "wcag21aa"]).analyze();
  expect(audit.violations.map(violation => [violation.id, violation.nodes.map(node => node.target)])).toEqual([]);
}

test("finishing the tour follows the account across browsers and funnels", async ({ page, browser, request, baseURL }) => {
  const viewer = account();
  await visit(page, viewer);
  await expectStep(page, 0);
  const next = tour(page).getByRole("button", { name: "Next", exact: true });
  await next.click();
  await expectStep(page, 1);
  await tour(page).getByRole("button", { name: "Back", exact: true }).click();
  await expectStep(page, 0);
  for (let index = 1; index < steps.length; index++) {
    await next.click();
    await expectStep(page, index);
  }
  await tour(page).getByRole("button", { name: "Got it", exact: true }).click();
  await expectWorkspace(page);
  expect(await savedPreference(request, viewer)).toBe(true);

  const otherBrowser = await browser.newContext({ baseURL });
  try {
    const otherPage = await otherBrowser.newPage();
    // This account last used a different funnel on its second device.
    await otherPage.addInitScript(() => localStorage.setItem("dr-shumard-active-funnel", "community"));
    const read = otherPage.waitForResponse(response =>
      new URL(response.url()).pathname === profilePath && response.request().method() === "GET");
    await visit(otherPage, viewer);
    expect((await read).ok()).toBe(true);
    await expectWorkspace(otherPage);
    await expect(otherPage.getByRole("button", { name: "Switch workspace, current Community referrals" })).toBeVisible();
    await otherPage.reload();
    await expectWorkspace(otherPage);

    // A second viewer on the same device still receives their own introduction.
    await visit(otherPage, account());
    await expectStep(otherPage, 0);
    await tour(otherPage).getByRole("button", { name: "Next", exact: true }).click();
    await expectStep(otherPage, 2); // This funnel has no split test.
  } finally {
    await otherBrowser.close();
  }
});

test("Show later preserves the step, waits a day and resumes on a new visit", async ({ page, request }) => {
  const viewer = account();
  const now = Date.now();
  await page.clock.setFixedTime(now);
  await visit(page, viewer);
  await tour(page).getByRole("button", { name: "Next", exact: true }).click();
  await expectStep(page, 1);
  await page.keyboard.press("Escape");
  await expect(pause(page)).toBeVisible();
  await pause(page).getByRole("button", { name: "Continue tour" }).click();
  await expectStep(page, 1);
  await tour(page).getByRole("button", { name: "Close tour" }).click();
  await pause(page).getByRole("button", { name: "Show later" }).click();
  await expectWorkspace(page);
  expect(await savedPreference(request, viewer)).toEqual({ remindAfter: now + 24 * 3600_000, step: expect.any(String) });
  await page.reload();
  await expectWorkspace(page);
  await page.clock.setFixedTime(now + 25 * 3600_000);
  await page.reload();
  await expectStep(page, 1);
  await page.addInitScript(() => localStorage.setItem("dr-shumard-active-funnel", "community"));
  await page.reload();
  await expectStep(page, 2); // Resume at the next available step in a funnel without variants.
});

test("on a small phone Skip tour stays open after a failed save and permits a retry", async ({ page, request }) => {
  const viewer = account();
  await page.setViewportSize({ width: 320, height: 568 });
  await visit(page, viewer);
  await expectStep(page, 0);
  const skip = tour(page).getByRole("button", { name: "Skip tour", exact: true });
  await expect(skip).toBeInViewport({ ratio: 1 });
  await expect(tour(page).getByRole("button", { name: "Next", exact: true })).toBeInViewport({ ratio: 1 });
  const bounds = await tour(page).boundingBox();
  expect(bounds.x).toBeGreaterThanOrEqual(0);
  expect(bounds.x + bounds.width).toBeLessThanOrEqual(320);
  await auditDialog(page);
  await page.route("**" + profilePath, route => route.fulfill({ status: 503, json: { error: "Try again" } }), { times: 1 });
  await skip.click();
  await expect(tour(page).getByRole("alert")).toBeVisible();
  await expectStep(page, 0);
  expect(await savedPreference(request, viewer)).toBeFalsy();
  await skip.click();
  await expectWorkspace(page);
  expect(await savedPreference(request, viewer)).toBe(true);
  await page.reload();
  await expectWorkspace(page);
});

test("closing offers permanent dismissal and the account menu can replay the guide", async ({ page, request }) => {
  const viewer = account();
  await page.goto("/?auth=signedout&sampleAccount=" + viewer);
  await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await visit(page, viewer);
  await tour(page).getByRole("button", { name: "Close tour" }).click();
  await expect(pause(page)).toBeVisible();
  await auditDialog(page);
  await pause(page).getByRole("button", { name: "Don’t show again", exact: true }).click();
  await expectWorkspace(page);
  expect(await savedPreference(request, viewer)).toBe(true);
  await page.reload();
  await expectWorkspace(page);
  await page.getByRole("button", { name: "Account and settings" }).click();
  await page.getByRole("menuitem", { name: "Analytics tour", exact: true }).click();
  await expectStep(page, 0);
  await page.keyboard.press("Escape");
  await expectWorkspace(page);
  expect(await savedPreference(request, viewer)).toBe(true);
});
