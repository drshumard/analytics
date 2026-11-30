import { expect, test } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

const cards = [
  "registrations", "attended", "cm:attendance-rate", "total_purchases", "fb_spend",
  "derived:cpa", "reg_page_visits", "fb_link_clicks", "replays",
];
const count = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 });
const currency = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const armName = id => id === "undetected" ? "Undetected" : "Variant " + id;

async function prepareReport(page) {
  const response = await page.request.get("/api/metrics?limit=365&expand=variants");
  expect(response.ok()).toBe(true);
  const { data } = await response.json();
  // Distinguish a missing bucket from a bucket that reports a real zero.
  delete data[0].variants.C;
  data[0].variants.undetected.registrations = 0;
  data[0].variants.A.fb_spend = 1234567.89;
  data[0].fb_spend = 1400000;
  await page.route("**/api/metrics?**", route => route.fulfill({ json: { data } }));
  await page.route("**/api/me", async route => {
    const profile = await route.fetch();
    const account = await profile.json();
    await route.fulfill({ response: profile, json: {
      ...account, preferences: { ...account.preferences, overview_cards: cards },
    } });
  });
  return data;
}

function metric(group, name) {
  return group.getByRole("button", { name: new RegExp("^Show " + name + " trend,") });
}

async function expectValues(card, label, pairs) {
  const full = pairs.map(([id, amount]) => armName(id) + " " + amount);
  await expect(card).toHaveAccessibleName("Show " + label + " trend, " + full.join(", "));
  for (const [id, amount] of pairs) {
    const value = card.locator('[data-variant="' + id + '"] .db-arm-value');
    await expect(value).toBeVisible();
    await expect(value).toHaveAttribute("title", amount);
  }
}

for (const width of [320, 1366]) {
  test("Overview pairs independently measured card values and preserves its grid at " + width + "px", async ({ page }) => {
    await page.setViewportSize({ width, height: 900 });
    const rows = await prepareReport(page);
    const [today, yesterday] = rows;
    await page.goto("/");
    const days = page.getByRole("navigation", { name: "Browse overview days" });
    const dates = days.getByRole("button", { name: /^(Mon|Tues|Wednes|Thurs|Fri|Satur|Sun)day,/ });
    const variants = page.getByRole("group", { name: "Overview variants" });
    const arm = id => variants.getByRole("button", { name: armName(id), exact: true });
    const all = variants.getByRole("button", { name: "All variants", exact: true });
    const group = page.getByRole("group", { name: /metrics, select a metric to chart/i });
    const registrations = metric(group, "Registrations");
    await expect(dates).toHaveCount(3);
    await expect(all).toHaveAttribute("aria-pressed", "true");
    const dateBounds = await days.boundingBox();
    const variantBounds = await variants.boundingBox();
    expect(dateBounds.x + dateBounds.width).toBeLessThan(variantBounds.x);
    expect(Math.abs(dateBounds.y - variantBounds.y)).toBeLessThan(2);
    await expect(registrations).toHaveAccessibleName("Show Registrations trend, " + count.format(today.registrations));
    await dates.first().click();
    await page.getByRole("button", { name: "Previous day", exact: true }).click();
    await expect(registrations).toHaveAccessibleName("Show Registrations trend, " + count.format(rows[3].registrations));
    await expect(dates).toHaveCount(3);
    await page.getByRole("button", { name: "Next day", exact: true }).click();
    await dates.last().click();
    await expect(registrations).toHaveAccessibleName("Show Registrations trend, " + count.format(today.registrations));

    await arm("A").click();
    await expectValues(registrations, "Registrations", [["A", count.format(today.variants.A.registrations)]]);
    await arm("B").click();
    const current = ["A", "B"];
    await expectValues(registrations, "Registrations", current.map(id => [id, count.format(today.variants[id].registrations)]));
    await expectValues(metric(group, "Ad spend"), "Ad spend", [["A", currency.format(today.variants.A.fb_spend)], ["B", "—"]]);

    const allCards = group.getByRole("button");
    await expect(allCards).toHaveCount(cards.length);
    const boxes = await registrations.locator(".db-arm-value").evaluateAll(nodes =>
      nodes.map(node => ({ left: node.getBoundingClientRect().left, right: node.getBoundingClientRect().right,
        y: node.getBoundingClientRect().y, color: getComputedStyle(node).color })));
    expect(boxes).toHaveLength(2);
    expect(boxes[0].right).toBeLessThanOrEqual(boxes[1].left + 1);
    expect(Math.abs(boxes[0].y - boxes[1].y)).toBeLessThan(2);
    expect(boxes[0].color).not.toBe(boxes[1].color);
    const amount = metric(group, "Ad spend").locator('[data-variant="A"] .db-arm-value');
    expect(await amount.evaluate(value => {
      const text = [...value.children].find(el => el.getClientRects().length > 0);
      const range = document.createRange();
      range.selectNodeContents(text);
      const bounds = range.getBoundingClientRect();
      const cell = value.parentElement.getBoundingClientRect();
      return bounds.left >= cell.left - 1 && bounds.right <= cell.right + 1;
    })).toBe(true);
    const rowCounts = await allCards.evaluateAll(buttons => {
      const rows = new Map();
      for (const button of buttons) {
        const top = Math.round(button.getBoundingClientRect().top);
        rows.set(top, (rows.get(top) ?? 0) + 1);
      }
      return [...rows.values()];
    });
    expect(rowCounts).toEqual(width === 320 ? [2, 2, 2, 2, 1] : [8, 1]);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);
    if (width === 320) {
      const audit = await new AxeBuilder({ page }).withTags(["wcag2a", "wcag2aa", "wcag21aa"]).analyze();
      expect(audit.violations.map(({ id }) => id)).toEqual([]);
    }

    await page.getByRole("button", { name: "Previous day", exact: true }).click();
    await expectValues(registrations, "Registrations", current.map(id => [id, count.format(yesterday.variants[id].registrations)]));
    await page.getByRole("button", { name: "Next day", exact: true }).click();
    await arm("C").click();
    await expect(arm("A")).toHaveAttribute("aria-pressed", "false");
    await expectValues(registrations, "Registrations", [["B", count.format(today.variants.B.registrations)], ["C", "—"]]);
    await arm("undetected").click();
    await expectValues(registrations, "Registrations", [["C", "—"], ["undetected", "0"]]);
    await arm("C").click();
    await expectValues(registrations, "Registrations", [["undetected", "0"]]);
    await arm("undetected").click();
    await expect(all).toHaveAttribute("aria-pressed", "true");

    await arm("A").click();
    await arm("B").click();
    await page.getByRole("button", { name: "7 days", exact: true }).click();
    const total = (id, key) => rows.slice(0, 7).reduce((sum, row) => sum + row.variants[id][key], 0);
    await expectValues(registrations, "Registrations", current.map(id => [id, count.format(total(id, "registrations"))]));
    await expectValues(metric(group, "Attendance rate"), "Attendance rate",
      current.map(id => [id, count.format(total(id, "attended") * 100 / total(id, "registrations")) + "%"]));
    await all.click();
    await expect(registrations).toHaveAccessibleName("Show Registrations trend, " +
      count.format(rows.slice(0, 7).reduce((sum, row) => sum + row.registrations, 0)));
    await page.getByRole("button", { name: "Switch workspace, current Main funnel" }).click();
    await page.getByRole("menuitem", { name: "Community referrals", exact: true }).click();
    await expect(variants).toHaveCount(0);
    await expect(page.getByRole("button", {name: "Switch workspace, current Community referrals"})).toBeVisible();
  });
}

test("a restored quick pair drives the trend and its analysis without changing the full comparison defaults", async ({ page }) => {
  const [today] = await prepareReport(page);
  await page.goto("/");
  const variants = page.getByRole("group", { name: "Overview variants" });
  const b = variants.getByRole("button", { name: "Variant B", exact: true });
  const u = variants.getByRole("button", { name: "Undetected", exact: true });
  await b.click();
  await u.click();
  const readPair = () => page.evaluate(() => new URL(location.href).searchParams.get("arms"));
  await expect.poll(readPair).toBe("B,undetected");
  await page.reload();
  await expect(b).toHaveAttribute("aria-pressed", "true");
  await expect(u).toHaveAttribute("aria-pressed", "true");
  await page.goBack();
  await expect(b).toHaveAttribute("aria-pressed", "true");
  await expect(u).toHaveAttribute("aria-pressed", "false");
  await page.goForward();
  await expect(u).toHaveAttribute("aria-pressed", "true");

  const trend = page.getByRole("region", { name: "Registrations trend" });
  await expect(trend.locator('[data-variant="B"].db-chart-arm-reading strong')).toHaveText(count.format(today.variants.B.registrations));
  await expect(trend.locator('[data-variant="undetected"].db-chart-arm-reading strong')).toHaveText("0");
  const compare = page.getByRole("tab", { name: "Compare variants", exact: true });
  const columns = page.getByRole("table", { name: "Metrics by variant" }).getByRole("columnheader");
  await compare.click();
  await expect(variants).toHaveCount(0);
  await expect(columns).toHaveText(["Metric", /Variant A.*Baseline/, /Variant B.*vs. Variant A/]);
  await page.getByRole("tab", { name: "Day at a glance" }).click();
  await trend.getByRole("button", { name: "Analysis", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Period analysis", exact: true })).toBeVisible();
  await expect(compare).toHaveAttribute("aria-selected", "true");
  await expect(columns).toHaveText(["Metric", /Variant B.*Baseline/, /Undetected.*vs. Variant B/]);
});
