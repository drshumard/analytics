import { expect, test } from "@playwright/test";

const number = new Intl.NumberFormat("en-US");
const dayLength = 86_400_000;

function utcDate(row) {
  const [month, day, year] = row.date.split("/").map(Number);
  return Date.UTC(year, month - 1, day);
}

function isoDate(row) {
  return new Date(utcDate(row)).toISOString().slice(0, 10);
}

function total(rows, key, arm) {
  return rows.reduce(
    (sum, row) => sum + (arm ? row.variants[arm] : row)[key],
    0,
  );
}

async function metricRows(request) {
  const response = await request.get("/api/metrics?limit=365&expand=variants");
  expect(response.ok()).toBe(true);
  return (await response.json()).data;
}

function registrationCard(page, rows) {
  return page.getByRole("button", {
    name:
      "Show Registrations trend, " +
      number.format(total(rows, "registrations")),
    exact: true,
  });
}

for (const width of [320, 1440]) {
  test(
    "Overview period shortcuts expose the correct totals at " + width + "px",
    async ({ page, request }) => {
      await page.setViewportSize({ width, height: 900 });
      const rows = await metricRows(request);
      const today = new Date(utcDate(rows[0]));
      const year = today.getUTCFullYear();
      const month = today.getUTCMonth();
      const since = (start) => rows.filter((row) => utcDate(row) >= start);
      const monthRows = since(Date.UTC(year, month, 1));

      await page.goto("/");
      await expect(
        page.getByRole("heading", { name: "Overview", exact: true }),
      ).toBeVisible();
      const picker = page.getByRole("group", { name: "Reporting period" });
      const button = (name) =>
        picker.getByRole("button", { name, exact: true });
      await expect(button("Day")).toHaveAttribute("aria-pressed", "true");
      await expect(registrationCard(page, [rows[0]])).toBeVisible();
      for (const label of [
        "Day",
        "7 days",
        "30 days",
        "This month",
        "More periods",
      ]) {
        await expect(button(label)).toBeInViewport({ ratio: 1 });
      }
      const popover = page.getByRole("dialog", {
        name: "More reporting periods",
      });
      await expect(popover).toHaveCount(0);

      for (const [label, days] of [
        ["7 days", since(+today - 6 * dayLength)],
        ["30 days", since(+today - 29 * dayLength)],
        ["This month", monthRows],
      ]) {
        await button(label).click();
        await expect(button(label)).toHaveAttribute("aria-pressed", "true");
        await expect(registrationCard(page, days)).toBeVisible();
      }
      for (const [label, days] of [
        ["Month to date · MTD", monthRows],
        [
          "Quarter to date · QTD",
          since(Date.UTC(year, month - (month % 3), 1)),
        ],
        ["Year to date · YTD", since(Date.UTC(year, 0, 1))],
      ]) {
        await button("More periods").click();
        await expect(
          popover.getByRole("button", { name: "Custom range" }),
        ).toBeVisible();
        await popover.getByRole("button", { name: label }).click();
        await expect(popover).toHaveCount(0);
        await expect(registrationCard(page, days)).toBeVisible();
      }
      await button("Day").click();
      await expect(registrationCard(page, [rows[0]])).toBeVisible();
      await page.getByRole("button", { name: "Previous day" }).click();
      await expect(registrationCard(page, [rows[1]])).toBeVisible();
      expect(
        await page.evaluate(
          () => document.documentElement.scrollWidth - innerWidth,
        ),
      ).toBe(0);
    },
  );
}

for (const width of [320, 1440]) {
  test(
    "a custom Overview range supplies cards, trends, comparison arms and the shared URL at " +
      width +
      "px",
    async ({ page, request }) => {
      await page.setViewportSize({ width, height: 900 });
      const rows = await metricRows(request);
      const selected = rows.slice(2, 5);
      const start = isoDate(selected.at(-1));
      const end = isoDate(selected[0]);
      await page.goto("/");
      await page.getByRole("button", { name: "More periods" }).click();
      const popover = page.getByRole("dialog", {
        name: "More reporting periods",
      });
      await popover.getByRole("button", { name: "Custom range" }).click();
      const apply = popover.getByRole("button", { name: "Apply range" });
      await popover.getByLabel("End date").fill(end);
      await expect(apply).toBeDisabled();
      await popover.getByLabel("Start date").fill(start);
      await apply.click();
      await expect(registrationCard(page, selected)).toBeVisible();
      const points = page
        .getByRole("group", { name: "Registrations by day" })
        .getByRole("button");
      await expect(points).toHaveCount(selected.length);
      for (const [index, row] of [...selected].reverse().entries()) {
        await expect(points.nth(index)).toHaveAccessibleName(
          new RegExp(
            ", Registrations: " + number.format(row.registrations) + "$",
          ),
        );
      }
      await expect(
        page.getByRole("tab", { name: "Period at a glance" }),
      ).toHaveAttribute("aria-selected", "true");
      await page.getByRole("tab", { name: "Compare variants" }).click();
      const signups = page.getByText("Signups", { exact: true });
      if (width === 320) await signups.click();
      const insight = page.getByRole("region", {
        name: "Registration efficiency",
      });
      const assertArms = async (days) => {
        for (const arm of ["A", "B"]) {
          const item = insight
            .getByRole("listitem")
            .filter({ hasText: "Variant " + arm });
          await expect(item).toContainText(
            number.format(total(days, "registrations", arm)) +
              " / " +
              number.format(total(days, "reg_page_visits", arm)),
          );
        }
      };
      await assertArms(selected);
      await expect(page).toHaveURL(
        (url) =>
          url.searchParams.get("period") === "custom" &&
          url.searchParams.get("from") === start &&
          url.searchParams.get("to") === end &&
          url.searchParams.get("compare") === "variants",
      );
      await page.reload();
      if (width === 320) await signups.click();
      await assertArms(selected);
      await page.getByRole("button", { name: "7 days", exact: true }).click();
      await assertArms(rows.slice(0, 7));
      await page.goBack();
      await assertArms(selected);
    },
  );
}

function scope(role, funnel) {
  return {
    authorization: "Bearer local-design-preview-" + role,
    "x-funnel": funnel,
  };
}

async function preferences(request, headers) {
  const response = await request.get("/api/me", { headers });
  expect(response.headers()["x-design-preview"]).toBe("synthetic");
  expect(response.ok()).toBe(true);
  return (await response.json()).preferences;
}

async function switchWorkspace(page, name) {
  await page.getByRole("button", { name: /Switch workspace/ }).click();
  await page.getByRole("menuitem", { name, exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Switch workspace, current " + name }),
  ).toBeVisible();
}

test("Overview saves ordered cards and an empty choice for the signed-in user in this workspace", async ({
  page,
  request,
}) => {
  const viewerCommunity = scope("viewer", "community");
  const viewerMain = scope("viewer", "analytics");
  const adminCommunity = scope("admin", "community");
  const previous = await preferences(request, viewerCommunity);
  const otherUser = await preferences(request, adminCommunity);
  const otherFunnel = await preferences(request, viewerMain);
  const editor = page.getByRole("dialog", { name: "Edit cards" });
  const edit = page.getByRole("button", { name: "Edit cards", exact: true });
  const save = async (expected) => {
    const saving = page.waitForRequest(
      (r) =>
        r.method() === "PUT" &&
        new URL(r.url()).pathname === "/api/me/preferences",
    );
    await editor.getByRole("button", { name: "Save changes" }).click();
    const write = await saving;
    expect(write.postDataJSON()).toEqual({
      preferences: { overview_cards: expected },
    });
    expect(write.headers()["x-funnel"]).toBe("community");
    await expect(editor).toHaveCount(0);
  };
  try {
    await page.goto("/?role=viewer");
    await switchWorkspace(page, "Community referrals");
    await edit.click();
    const checked = editor.getByRole("checkbox", { checked: true });
    while (await checked.count()) await checked.first().uncheck();
    await editor
      .getByRole("checkbox", { name: "Purchases", exact: true })
      .check();
    await editor
      .getByRole("checkbox", { name: "Attendance rate", exact: true })
      .check();
    await editor
      .getByRole("button", { name: "Move Attendance rate up" })
      .click();
    const chosen = ["cm:attendance-rate", "total_purchases"];
    await save(chosen);
    const cards = page.getByRole("button", { name: /^Show .* trend,/ });
    for (const reload of [false, true]) {
      if (reload) await page.reload();
      await expect(cards).toHaveCount(2);
      await expect(cards.nth(0)).toHaveAccessibleName(
        /^Show Attendance rate trend,/,
      );
      await expect(cards.nth(1)).toHaveAccessibleName(/^Show Purchases trend,/);
    }
    // Editing and cancelling must retain the saved preference.
    await edit.click();
    await editor
      .getByRole("checkbox", { name: "Purchases", exact: true })
      .uncheck();
    await editor.getByRole("button", { name: "Cancel", exact: true }).click();
    expect(
      (await preferences(request, viewerCommunity)).overview_cards,
    ).toEqual(chosen);

    await edit.click();
    while (await checked.count()) await checked.first().uncheck();
    await save([]);
    await page.reload();
    await expect(edit).toBeVisible();
    await expect(
      page.getByText("No metric cards selected.", { exact: false }),
    ).toBeVisible();
    await expect(cards).toHaveCount(0);
    const saved = await preferences(request, viewerCommunity);
    expect(saved.overview_cards).toEqual([]);
    expect(saved.summary_cards).toEqual(previous.summary_cards);
    expect(await preferences(request, adminCommunity)).toEqual(otherUser);
    expect(await preferences(request, viewerMain)).toEqual(otherFunnel);
    await switchWorkspace(page, "Main funnel");
    await expect(
      page.getByRole("button", { name: /^Show Registrations trend,/ }),
    ).toBeVisible();
    await switchWorkspace(page, "Community referrals");
    await expect(
      page.getByText("No metric cards selected.", { exact: false }),
    ).toBeVisible();
    await expect(cards).toHaveCount(0);
    // A separate page signs in as another fixture user in the same workspace.
    const admin = await page.context().newPage();
    try {
      await admin.goto("/?role=admin");
      await expect(
        admin.getByRole("button", {
          name: "Switch workspace, current Community referrals",
        }),
      ).toBeVisible();
      await expect(
        admin.getByRole("button", { name: /^Show Referrals enrolled trend,/ }),
      ).toBeVisible();
    } finally {
      await admin.close();
    }
  } finally {
    const restore = await request.put("/api/me/preferences", {
      headers: viewerCommunity,
      data: {
        preferences: { overview_cards: previous.overview_cards ?? null },
      },
    });
    expect(restore.ok()).toBe(true);
  }
});

test("custom Overview dates can reach historical records beyond the first 400 days", async ({
  page,
  request,
}) => {
  const base = (await metricRows(request))[0];
  const latest = utcDate(base);
  const dateFormat = new Intl.DateTimeFormat("en-US", {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    timeZone: "UTC",
  });
  const history = Array.from({ length: 401 }, (_, index) => ({
    ...base,
    date: dateFormat.format(latest - index * dayLength),
  }));
  const oldest = history.at(-1);
  oldest.registrations = 37;
  oldest.variants = {
    ...base.variants,
    A: { ...base.variants.A, registrations: 16, reg_page_visits: 71 },
    B: { ...base.variants.B, registrations: 9, reg_page_visits: 39 },
  };
  const offsets = [];
  await page.route("**/api/metrics?**", (route) => {
    const params = new URL(route.request().url()).searchParams;
    const offset = Number(params.get("offset"));
    const limit = Number(params.get("limit"));
    offsets.push(offset);
    return route.fulfill({
      json: {
        data: history.slice(offset, offset + limit),
        total: history.length,
      },
    });
  });
  await page.goto("/");
  await page.getByRole("button", { name: "More periods" }).click();
  const popover = page.getByRole("dialog", { name: "More reporting periods" });
  await popover.getByRole("button", { name: "Custom range" }).click();
  await popover.getByLabel("Start date").fill(isoDate(oldest));
  await popover.getByLabel("End date").fill(isoDate(oldest));
  await popover.getByRole("button", { name: "Apply range" }).click();
  await expect(registrationCard(page, [oldest])).toBeVisible();
  expect(offsets).toContain(400);
  await page.getByRole("tab", { name: "Compare variants" }).click();
  const card = page.getByRole("region", { name: "Registration efficiency" });
  await expect(
    card.getByRole("listitem").filter({ hasText: "Variant A" }),
  ).toContainText("16 / 71");
  await expect(
    card.getByRole("listitem").filter({ hasText: "Variant B" }),
  ).toContainText("9 / 39");
});

for (const metric of ["CPA", "Attendance rate"]) {
  test(
    "Overview hands the selected " +
      metric +
      " and reporting period to Analysis",
    async ({ page, request }) => {
      const lastWeek = (await metricRows(request)).slice(0, 7);
      const value =
        metric === "CPA"
          ? new Intl.NumberFormat("en-US", {
              style: "currency",
              currency: "USD",
            }).format(
              total(lastWeek, "fb_spend") / total(lastWeek, "total_purchases"),
            )
          : new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 }).format(
              (100 * total(lastWeek, "attended")) /
                total(lastWeek, "registrations"),
            ) + "%";
      await page.route("**/api/me", async (route) => {
        const response = await route.fetch();
        const account = await response.json();
        account.preferences = {
          ...account.preferences,
          overview_cards: [
            "registrations",
            "derived:cpa",
            "cm:attendance-rate",
          ],
        };
        await route.fulfill({ response, json: account });
      });
      await page.goto("/");
      await page.getByRole("button", { name: "7 days", exact: true }).click();
      await page
        .getByRole("button", {
          name: "Show " + metric + " trend, " + value,
          exact: true,
        })
        .click();
      await page
        .getByRole("region", { name: metric + " trend" })
        .getByRole("button", { name: "Analysis", exact: true })
        .click();
      await expect(
        page.getByRole("heading", { name: "Period analysis" }),
      ).toBeVisible();
      const report = page.getByRole("region", { name: "Metric trends" });
      await expect(
        report.getByRole("combobox", { name: "Choose chart metric" }),
      ).toHaveText(metric);
      await expect(report.locator(".pa-total")).toHaveText(value);
      await expect(
        report.getByRole("slider", { name: metric + " by day" }),
      ).toHaveAttribute("aria-valuemax", "7");
    },
  );
}
