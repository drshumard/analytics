import { expect, test } from "@playwright/test";
import { fixtureHeaders, useFixtureAccount } from "./fixture-account.js";

const defaultRoute = "/api/ab-test/comparison-defaults";

async function chooseWorkspace(page, name) {
  await page.getByRole("button", { name: /Switch workspace/ }).click();
  await page.getByRole("menuitem", { name, exact: true }).click();
  await expect(page.getByRole("button", { name: "Switch workspace, current " + name })).toBeVisible();
}

test("comparison metrics survive reload and are shared between both reports for the same account", async ({ page, request }) => {
  const headers = fixtureHeaders("comparison-viewer");
  const previous = (await (await request.get("/api/me", { headers })).json()).preferences;
  await useFixtureAccount(page, "comparison-viewer");
  const picker = page.getByRole("dialog", { name: "Comparison metrics" });
  const table = page.getByRole("table", { name: "Metrics by variant" });
  const expectSelection = async () => {
    await expect(table.getByRole("rowheader")).toHaveCount(2);
    await expect(table.getByRole("rowheader", { name: "Registrations", exact: true })).toBeVisible();
    await expect(table.getByRole("rowheader", { name: "Paid ads", exact: true })).toBeVisible();
  };

  try {
    await page.goto("/?role=viewer&compare=variants");
    await page.getByRole("button", { name: /^Metrics/ }).click();
    await picker.getByRole("button", { name: "Clear", exact: true }).click();
    await picker.getByRole("checkbox", { name: "Registrations", exact: true }).check();
    await picker.getByRole("checkbox", { name: "Paid ads", exact: true }).check();

    // A failed write should leave the draft in place so Apply can be retried.
    await page.route("**/api/me/preferences", route => route.fulfill({ status: 503, json: { error: "Unavailable" } }), { times: 1 });
    await picker.getByRole("button", { name: "Apply metrics" }).click();
    await expect(picker.getByRole("alert")).toBeVisible();
    await expect(picker.getByRole("checkbox", { name: "Paid ads", exact: true })).toBeChecked();
    await picker.getByRole("button", { name: "Apply metrics" }).click();
    await expect(picker).toHaveCount(0);
    await expectSelection();
    await page.reload();
    await expectSelection();
    await page.getByRole("button", { name: "Period analysis", exact: true }).click();
    await page.getByRole("tab", { name: "Compare variants", exact: true }).click();
    await expectSelection();
    await page.reload();
    await expect(page.getByRole("tab", { name: "Compare variants" })).toHaveAttribute("aria-selected", "true");
    await expectSelection();

    const saved = (await (await request.get("/api/me", { headers })).json()).preferences;
    expect(saved.comparison_metrics).toEqual(["registrations", "purchases_fb"]);
    expect(saved.overview_cards).toEqual(previous.overview_cards);
    const separate = await request.get("/api/me", { headers: fixtureHeaders("other-viewer") });
    expect((await separate.json()).preferences.comparison_metrics).toBeUndefined();
  } finally {
    await request.put("/api/me/preferences", { headers, data: {
      preferences: { comparison_metrics: previous.comparison_metrics ?? null },
    } });
  }
});

test("Period analysis restores a newly added summary metric and its label", async ({ page, request }) => {
  const headers = fixtureHeaders("summary-viewer");
  const previous = (await (await request.get("/api/me", { headers })).json()).preferences;
  await useFixtureAccount(page, "summary-viewer");
  try {
    await page.goto("/?role=viewer&view=analysis");
    await page.getByRole("button", { name: "Configure metrics", exact: true }).click();
    const editor = page.getByRole("dialog", { name: "Configure metrics" });
    await editor.getByRole("button", { name: /Add card/ }).click();
    await editor.getByRole("combobox", { name: "Metric to add" }).click();
    await page.getByRole("option", { name: "45 min", exact: true }).click();
    await editor.getByRole("textbox", { name: /^Label for card/ }).last().fill("Watched 45 minutes");
    await editor.getByRole("button", { name: "Save", exact: true }).click();
    await expect(editor).toHaveCount(0);
    await page.reload();
    await expect(page.getByRole("table", { name: "Metric totals by period" })
      .getByRole("button", { name: "Watched 45 minutes" })).toBeVisible();
    const saved = (await (await request.get("/api/me", { headers })).json()).preferences;
    expect(saved.summary_cards).toContainEqual(expect.objectContaining({ key: "stayed_45", label: "Watched 45 minutes" }));
  } finally {
    await request.put("/api/me/preferences", { headers, data: { preferences: { summary_cards: previous.summary_cards ?? null } } });
  }
});

test("an admin can set the starting variants and baseline for everyone in one funnel", async ({ page, browser, request }) => {
  // Use a second split-test funnel so shared settings stay isolated from parallel tests on Main.
  async function enableCommunityComparison(tab) {
    await tab.route("**/api/me/funnels", async route => {
      const response = await route.fetch();
      const body = await response.json();
      body.meta.find(funnel => funnel.key === "community").split_test = true;
      await route.fulfill({ response, json: body });
    });
  }
  async function openComparison(tab, viewer = false) {
    await enableCommunityComparison(tab);
    await tab.goto(viewer ? "/?role=viewer" : "/");
    await chooseWorkspace(tab, "Community referrals");
    await tab.getByRole("tab", { name: "Compare variants", exact: true }).click();
  }
  const admin = fixtureHeaders("admin", "community");
  const viewer = fixtureHeaders("viewer", "community");
  const original = await request.get(defaultRoute, { headers: admin });
  expect(original.ok()).toBe(true);
  const previous = await original.json();
  const desired = { variants: ["B", "C"], baseline: "C" };
  const otherContext = await browser.newContext({ baseURL: test.info().project.use.baseURL, viewport: {width: 390, height: 844} });
  try {
    await request.put(defaultRoute, { headers: admin, data: { variants: ["A", "B"], baseline: "A" } });
    await openComparison(page);
    const arm = (label) => page.getByRole("button", { name: "Variant " + label, exact: true });
    await arm("C").click();
    await arm("A").click();
    await page.getByRole("combobox", { name: "Baseline variant" }).click();
    await page.getByRole("option", { name: "Variant C", exact: true }).click();
    const saved = page.waitForResponse(r => new URL(r.url()).pathname === defaultRoute && r.request().method() === "PUT");
    await page.getByRole("button", { name: "Save as workspace default" }).click();
    expect((await saved).ok()).toBe(true);
    const tab = await otherContext.newPage();
    await openComparison(tab, true);
    const table = tab.getByRole("table", { name: "Metrics by variant" });
    await expect(table.getByRole("columnheader")).toHaveText(["Metric", /Variant C.*Baseline/, /Variant B.*vs. Variant C/]);
    await tab.reload();
    await expect(table.getByRole("columnheader")).toHaveText(["Metric", /Variant C.*Baseline/, /Variant B.*vs. Variant C/]);
    await tab.getByRole("button", { name: /Choose variants/ }).click();
    await expect(tab.getByText("Save as workspace default", { exact: true })).toHaveCount(0);
    expect((await request.put(defaultRoute, {headers: viewer, data: desired})).status()).toBe(403);
    expect((await request.put(defaultRoute, {headers: admin, data: {variants: ["B"], baseline:"C"}})).status()).toBe(400);
    expect(await (await request.get(defaultRoute, { headers: viewer })).json()).toEqual(desired);
    expect(await (await request.get(defaultRoute, { headers: fixtureHeaders("viewer") })).json()).toEqual({ variants: ["A","B"], baseline: "A" });
  } finally {
    await otherContext.close();
    await request.put(defaultRoute, { headers: admin, data: previous });
  }
});
