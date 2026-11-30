import { expect, test } from "@playwright/test";

const longLabel = "Registrations from the on-demand webinar replay";
const trafficSource = {
  column_name: "purchases_cpa",
  source_label: "CPA Traffic",
  display_label: "CPA Traffic Funnel",
};

async function useRecordsFixture(page, customCPA) {
  await page.route("**/api/me/funnels", async (route) => {
    const response = await route.fetch();
    const body = await response.json();
    body.meta.find((funnel) => funnel.key === "analytics").sources.push(trafficSource);
    await route.fulfill({ response, json: body });
  });
  await page.route("**/api/lenses", async (route) => {
    const response = await route.fetch();
    const body = await response.json();
    body.data.find((lens) => lens.id === "default-all").metrics.push(trafficSource.column_name);
    body.data.push({ id: "registrations-only", name: "Registrations only", metrics: ["registrations"] });
    await route.fulfill({ response, json: body });
  });
  await page.route("**/api/custom-metrics", (route) => {
    const data = [{ id: "replay-registrations", name: longLabel, formula: "registrations", format: "number" }];
    // The saved formula intentionally differs from spend / total purchases.
    if (customCPA) data.push({ id: "custom-acquisition", name: "CPA", formula: "fb_spend / registrations", format: "currency" });
    return route.fulfill({ json: { data } });
  });
  await page.route("**/api/metrics?**", async (route) => {
    const response = await route.fetch();
    const body = await response.json();
    const cases = [
      { fb_spend: 90, total_purchases: 3, purchases: 3, purchases_cpa: 2, registrations: 6 },
      { fb_spend: 0, total_purchases: 2, purchases: 2 },
      { fb_spend: 90, total_purchases: 0, purchases: 0 },
      { fb_spend: null, total_purchases: 2, purchases: 2 },
      { fb_spend: 24, total_purchases: null, purchases: 4 },
      { fb_spend: "12.50", total_purchases: "2", purchases: "2" },
    ];
    cases.forEach((values, index) => {
      const total = Number(values.total_purchases ?? values.purchases);
      Object.assign(body.data[index], {
        purchases_fb: total - (values.purchases_cpa ?? 0),
        purchases_native: 0,
        purchases_retargeting: 0,
        purchases_cpa: 0,
        ...values,
      });
    });
    await route.fulfill({ response, json: body });
  });
  await page.goto("/?view=records");
  return page.getByRole("table", { name: "Daily performance records" });
}

async function inspectAtScroll(table, fraction) {
  return table.evaluate(async (element, position) => {
    const viewport = element.closest('[role="region"]');
    const maxScroll = viewport.scrollWidth - viewport.clientWidth;
    viewport.scrollLeft = Math.round(position * maxScroll);
    await new Promise(requestAnimationFrame);
    const header = element.tHead.rows[0];
    const first = element.tBodies[0].rows[0];
    const ends = [header, first].map((row) => [...row.cells].slice(-2).map((cell) => {
      const rect = cell.getBoundingClientRect();
      const front = document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2);
      return { left: rect.left, right: rect.right, visible: cell.contains(front) };
    }));
    return {
      maxScroll, actual: viewport.scrollLeft, right: viewport.getBoundingClientRect().left + viewport.clientLeft + viewport.clientWidth,
      regularLeft: first.cells[first.cells.length - 4].getBoundingClientRect().left,
      overflow: document.documentElement.scrollWidth - window.innerWidth, ends,
    };
  }, fraction);
}

for (const width of [320, 1440]) {
  test(`records pin purchase outcomes and wrap metric headers at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 900 });
    const table = await useRecordsFixture(page, true);
    const headers = table.getByRole("columnheader");
    await expect(headers.nth(-3)).toHaveAccessibleName("Actions");
    await expect(headers.nth(-2)).toHaveText("Total Purchases");
    await expect(headers.last()).toHaveText("CPA");
    await expect(table.getByRole("columnheader", { name: "CPA", exact: true })).toHaveCount(1);

    const row = table.locator("tbody tr").first();
    const cells = row.locator("td");
    await expect(cells.nth(-3).getByRole("button", { name: /^Actions for/ })).toHaveCount(1);
    await expect(cells.nth(-2)).toHaveText("3");
    await expect(cells.last()).toHaveText("$15.00");
    const traffic = table.getByRole("columnheader", { name: trafficSource.display_label, exact: true });
    const trafficIndex = await traffic.evaluate((cell) => cell.cellIndex);
    await expect(cells.nth(trafficIndex)).toHaveText("2");

    const longHeader = table.getByRole("columnheader", { name: longLabel, exact: true });
    const misaligned = await table.locator("thead th[scope=col]").evaluateAll((headers) =>
      headers.filter((header) => getComputedStyle(header.querySelector(".archive-column-name") ?? header).textAlign !== "center")
        .map((header) => header.textContent.trim()),
    );
    expect(misaligned).toEqual([]);
    const metricAlignment = await row.locator("td.archive-metric-cell").evaluateAll(
      (metrics) => [...new Set(metrics.map(cell => getComputedStyle(cell).textAlign))],
    );
    expect(metricAlignment).toEqual(["center"]);

    const cpa = headers.last();
    const purchases = headers.nth(-2);
    const longIndex = await longHeader.evaluate((cell) => cell.cellIndex);
    for (const [header, cell] of [[longHeader, cells.nth(longIndex)], [cpa, cells.last()]]) {
      await expect(header).toHaveAttribute("data-calculated", "true");
      await expect(header).toHaveAttribute("title", /calculat/i);
      await expect(cell).toHaveAttribute("data-calculated", "true");
    }
    for (const item of [traffic, cells.nth(trafficIndex), purchases, cells.nth(-2)]) {
      await expect(item).not.toHaveAttribute("data-calculated", "true");
    }
    const colors = (cell) => cell.evaluate((el) => {
      const style = getComputedStyle(el);
      return [style.backgroundColor, style.color, style.fontWeight];
    });
    expect(await colors(cells.nth(longIndex))).not.toEqual(await colors(cells.nth(trafficIndex)));
    expect(await colors(cells.last())).not.toEqual(await colors(cells.nth(-2)));

    const layout = await longHeader.evaluate((cell) => {
      const range = document.createRange();
      const text = document.createTreeWalker(cell.querySelector(".archive-column-name"), NodeFilter.SHOW_TEXT).nextNode();
      range.selectNodeContents(text);
      const lines = [...range.getClientRects()].filter((rect) => rect.width);
      return {
        overflowWrap: getComputedStyle(text.parentElement).overflowWrap,
        lines: new Set(lines.map((rect) => Math.round(rect.top))).size,
        textFits: cell.scrollWidth <= cell.clientWidth + 1,
        width: cell.getBoundingClientRect().width,
      };
    });
    expect(layout.lines).toBeGreaterThan(1);
    expect(layout.width).toBeLessThan(200);
    expect(layout.textFits).toBe(true);
    expect(["anywhere", "break-word"]).toContain(layout.overflowWrap);

    await table.locator("thead").scrollIntoViewIfNeeded();
    let origin;
    for (const fraction of [0, 0.5, 1]) {
      const view = await inspectAtScroll(table, fraction);
      expect(view.maxScroll).toBeGreaterThan(50);
      expect(Math.abs(view.actual - view.maxScroll * fraction)).toBeLessThan(2);
      expect(view.overflow).toBe(0);
      origin ??= view;
      expect(Math.abs(origin.regularLeft - view.regularLeft - view.actual)).toBeLessThan(2);
      for (const [purchases, cpa] of view.ends) {
        expect(purchases.visible).toBe(true);
        expect(cpa.visible).toBe(true);
        expect(Math.abs(cpa.right - view.right)).toBeLessThan(2);
        expect(Math.abs(purchases.right - cpa.left)).toBeLessThan(2);
        expect(Math.abs(purchases.left - origin.ends[0][0].left)).toBeLessThan(2);
      }
    }

    const pane = page.getByRole("region", { name: "Daily records columns" });
    await pane.focus();
    // WebKit scrolls while the key is held. Give it a frame between keydown and keyup.
    await pane.press("ArrowLeft", { delay: 50 });
    await expect.poll(() => pane.evaluate((el) => el.scrollWidth - el.clientWidth - el.scrollLeft)).toBeGreaterThan(0);

    const actions = cells.nth(-3).getByRole("button");
    await actions.focus();
    await actions.press("Enter");
    await expect(page.getByRole("menuitem", { name: "Open day" })).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(actions).toBeFocused();

    await inspectAtScroll(table, 0);
    const checkbox = row.getByRole("checkbox");
    await checkbox.press("Space");
    await expect(checkbox).toBeChecked();
    await checkbox.press("Space");
    await expect(checkbox).not.toBeChecked();

    await page.getByRole("button", { name: /Metric lens:/ }).click();
    await page.getByRole("menuitem", { name: "Registrations only", exact: true }).click();
    await expect(traffic).toHaveCount(0);
    await expect(headers.nth(-2)).toHaveText("Total Purchases");
    await expect(cells.last()).toHaveText("$15.00");
  });
}

test("records calculate fallback CPA from reported spend and purchases", async ({ page }) => {
  const table = await useRecordsFixture(page, false);
  await expect(table.getByRole("columnheader").last()).toHaveText("CPA");
  const rows = table.locator("tbody tr");
  await expect(table.getByRole("columnheader").last()).toHaveAttribute("data-calculated", "true");
  await expect(rows.first().locator("td").last()).toHaveAttribute("data-calculated", "true");
  const samples = [["3", "$30.00"], ["2", "$0.00"], ["0", /—/], ["2", /—/], ["4", "$6.00"], ["2", "$6.25"]];
  for (const [index, [purchases, cpa]] of samples.entries()) {
    const cells = rows.nth(index).locator("td");
    await expect(cells.nth(-2)).toHaveText(purchases);
    await expect(cells.last()).toHaveText(cpa);
  }
});
