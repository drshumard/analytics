import { expect, test } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";
import { useFixtureAccount } from "./fixture-account.js";

test("daily variant rates follow the selected date and baseline independently of the overview filter", async ({
  page,
}) => {
  await page.route("**/api/metrics?**", async (route) => {
    const response = await route.fetch();
    const { data } = await response.json();
    // Use different denominators on consecutive days so adding days or applying
    // the overview's single-arm filter would give visibly incorrect results.
    data[0].variants.A = {
      reg_page_visits: 100,
      registrations: 40,
      attended: 20,
      purchases: 4,
    };
    data[0].variants.B = {
      reg_page_visits: 50,
      registrations: 30,
      attended: 21,
      purchases: 3,
    };
    data[1].variants.A = {
      reg_page_visits: 200,
      registrations: 20,
      attended: 8,
      purchases: 1,
    };
    data[1].variants.B = {
      reg_page_visits: 100,
      registrations: 40,
      attended: 10,
      purchases: 0,
    };
    await route.fulfill({ response, json: { data } });
  });
  await page.goto("/");
  await page.getByRole("button", { name: "Variant: All variants" }).click();
  await page.getByRole("menuitem", { name: "Variant B" }).click();
  await page.getByRole("tab", { name: "Compare variants" }).click();
  const card = page.getByRole("region", { name: "Registration efficiency" });
  await expect(card).toContainText("+20 pp");
  await expect(card).toContainText("40 / 100");
  await expect(card).toContainText("30 / 50");
  await page.getByRole("combobox", { name: "Baseline variant" }).click();
  await page.getByRole("option", { name: "Variant B" }).click();
  await expect(card).toContainText("−20 pp");
  await page.getByRole("button", { name: "Previous day" }).click();
  await expect(card).toContainText("−30 pp");
  await expect(card).toContainText("20 / 200");
  await expect(page).toHaveURL(/compare=variants/);
  await page.reload();
  await expect(card).toContainText("+30 pp");
  await page.getByRole("tab", { name: "Day at a glance" }).click();
  await expect(
    page.getByRole("group", { name: /Daily metrics/ }),
  ).toBeVisible();
  await expect(page).not.toHaveURL(/compare=/);
  await page.goBack();
  await expect(card).toContainText("+30 pp");
});

test("phone comparison supports four variants, choosing a card and dates before the test", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 740 });
  const response = await page.request.get("/api/metrics?limit=1");
  const { data } = await response.json();
  const [month, day, year] = data[0].date.split("/");
  await page.route("**/api/ab-test/start", (route) =>
    route.fulfill({ json: { start: [year, month, day].join("-") } }),
  );
  await page.goto("/?compare=variants");
  await expect(
    page.getByRole("tab", { name: "Compare variants" }),
  ).toHaveAttribute("aria-selected", "true");
  await page.getByRole("button", { name: /Choose variants/ }).click();
  await page.getByRole("menuitemcheckbox", { name: "Variant C" }).click();
  await page.getByRole("menuitemcheckbox", { name: "Undetected" }).click();
  await page.keyboard.press("Escape");
  await page.getByText("Attendance", { exact: true }).click();
  const card = page.getByRole("region", { name: "Attendance rate" });
  await expect(card).toBeVisible();
  await expect(card).toContainText("Undetected");
  await expect(card).toContainText("Variant C");
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(
    320,
  );
  const audit = await new AxeBuilder({ page })
    .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
    .analyze();
  expect(audit.violations.map(({ id }) => id)).toEqual([]);
  await page.getByRole("button", { name: "Previous day" }).click();
  await expect(
    page.getByRole("heading", { name: "This day predates the split test" }),
  ).toBeVisible();
  await expect(card).toHaveCount(0);
  await page.getByRole("button", { name: "Next day" }).click();
  await expect(
    page.getByRole("group", { name: "Variant comparison highlights" }),
  ).toBeVisible();
  await page.getByRole("button", { name: /Switch workspace/ }).click();
  await page.getByRole("menuitem", { name: "Community referrals" }).click();
  await expect(page.getByRole("tab", { name: "Compare variants" })).toHaveCount(
    0,
  );
});

test("period comparison cards respond to the period and preserve independent table controls", async ({
  page,
}) => {
  await useFixtureAccount(page, "period-cards");
  await page.goto("/?view=analysis");
  await page.getByRole("tab", { name: "Compare variants" }).click();
  await expect(
    page.getByRole("region", { name: "Purchase yield" }),
  ).toBeVisible();
  const report = page.getByRole("region", {
    name: "Variant comparison",
    exact: true,
  });
  await expect(report).toContainText("30 eligible days");
  await page.getByRole("button", { name: /Last 30 days/ }).click();
  await page.getByRole("button", { name: "Yesterday", exact: true }).click();
  await expect(report).toContainText("1 eligible day");
  await page.getByRole("button", { name: /^Metrics/ }).click();
  const picker = page.getByRole("dialog", { name: "Comparison metrics" });
  await picker.getByRole("button", { name: "Clear", exact: true }).click();
  await picker
    .getByRole("checkbox", { name: "Registrations", exact: true })
    .check();
  await picker.getByRole("button", { name: "Apply metrics" }).click();
  await expect(
    page.getByRole("table", { name: "Metrics by variant" }).getByRole("row"),
  ).toHaveCount(2);
  await expect(
    page.getByRole("region", { name: "Purchase yield" }),
  ).toBeVisible();
});

test("the phone Overview keeps date controls, two KPI columns and event order across phone widths", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 844 });
  await page.goto("/");
  const metrics = page.getByRole("group", { name: /Daily metrics/ });
  await expect(metrics).toBeVisible();
  await page.evaluate(() => document.fonts.ready);
  let firstTop;
  for (const width of [320, 375, 390, 430]) {
    await page.setViewportSize({ width, height: 844 });
    const positions = await metrics.getByRole("button").evaluateAll((cards) =>
      cards.map((card) => {
        const { x, y, width } = card.getBoundingClientRect();
        return { x, y, width };
      }),
    );
    expect(positions).toHaveLength(4);
    const [first, second, third, fourth] = positions;
    expect(first.y).toBe(second.y);
    expect(third.y).toBe(fourth.y);
    expect(third.x).toBe(first.x);
    expect(second.x).toBe(fourth.x);
    expect(first.width * 2).toBeGreaterThan(width - 24);
    firstTop ??= first.y;
    expect(Math.abs(first.y - firstTop)).toBeLessThan(2);
    const prev = await page
      .getByRole("button", { name: "Previous day", exact: true })
      .boundingBox();
    const date = await page
      .getByRole("button", { name: "Jump to date" })
      .boundingBox();
    const next = await page
      .getByRole("button", { name: "Next day", exact: true })
      .boundingBox();
    for (const target of [prev, date, next])
      expect(target.height).toBeGreaterThanOrEqual(44);
    expect(prev.x + prev.width).toBeLessThanOrEqual(date.x + 1);
    expect(date.x + date.width).toBeLessThanOrEqual(next.x + 1);
    const volume = await page
      .getByRole("heading", { name: "Event volume" })
      .boundingBox();
    const trend = await page
      .getByRole("heading", { name: "Registrations trend" })
      .boundingBox();
    expect(volume.y).toBeLessThan(trend.y);
  }
});
