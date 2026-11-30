import { expect, test } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

test("phone day navigation preserves missing dates, selection and browser history", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 812 });
  let yesterday;
  await page.route("**/api/metrics?**", async (route) => {
    const response = await route.fetch();
    const result = await response.json();
    yesterday = result.data[1].date;
    result.data = result.data.filter((row) => row.date !== yesterday);
    await route.fulfill({ response, json: result });
  });
  await page.goto("/");
  await expect(
    page.getByRole("heading", { name: "Daily brief", exact: true }),
  ).toBeVisible();
  const initialDate = await page
    .locator("[aria-current=date]")
    .getAttribute("aria-label");
  await page.getByRole("button", { name: "Previous day", exact: true }).click();
  await expect(
    page.getByRole("heading", { name: /No report for/ }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Previous day", exact: true }).click();
  await expect(
    page.getByRole("heading", { name: /No report for/ }),
  ).toHaveCount(0);
  await page.reload();
  await expect(
    page.getByRole("heading", { name: "Daily brief", exact: true }),
  ).toBeVisible();
  await page.goBack();
  await expect(
    page.getByRole("heading", { name: /No report for/ }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Next day", exact: true }).click();
  await expect(page.locator("[aria-current=date]")).toHaveAttribute(
    "aria-label",
    initialDate,
  );
  const calendar = page.getByRole("button", { name: "Jump to date" });
  await calendar.click();
  await expect(page.getByRole("grid")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(calendar).toBeFocused();
  await expect(
    page.getByRole("button", { name: "Next day", exact: true }),
  ).toBeDisabled();
});

test("search and analyze selected records, then compare variants", async ({
  page,
}) => {
  await page.goto("/?view=records");
  await page.getByRole("searchbox").fill("today");
  const todayRow = page.getByRole("table").getByRole("row").nth(1);
  await expect(todayRow.getByRole("button", { name: /^Open / })).toBeVisible();
  await expect(todayRow).not.toContainText(/today so far/i);
  await page.getByRole("searchbox").fill("Monday");
  const checks = page.getByRole("checkbox");
  await expect(checks.nth(1)).toBeVisible();
  await checks.nth(1).click();
  await checks.nth(2).click();
  await page.getByRole("button", { name: "Analyze selection" }).click();
  await expect(
    page.getByRole("heading", { name: "Period analysis", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText(/2 selected days|2 days selected/i).first(),
  ).toBeVisible();
  await page.getByRole("tab", { name: /variant/i }).click();
  await expect(page.getByText(/Variant A/i).first()).toBeVisible();
});

test("viewer navigation, workspace switches and recovery entry points", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/?role=viewer&view=query");
  await expect(
    page.getByRole("heading", { name: "Daily brief", exact: true }),
  ).toBeVisible();
  const nav = page.getByRole("button", { name: "Open navigation" });
  await nav.click();
  const menu = page.getByRole("menu");
  await expect(
    menu.getByRole("menuitem", { name: "Daily brief" }),
  ).toBeVisible();
  for (const name of ["Data explorer", "Metric settings", "AI worker"]) {
    await expect(menu.getByRole("menuitem", { name })).toHaveCount(0);
  }
  await page.keyboard.press("Escape");
  await expect(nav).toBeFocused();
  await page
    .getByRole("button", { name: /Switch workspace, current Main funnel/ })
    .click();
  await page.getByRole("menuitem", { name: "Community referrals" }).click();
  await expect(
    page.getByText("Referrals enrolled", { exact: true }).first(),
  ).toBeVisible();
  await expect(page.getByRole("button", { name: /All variants/ })).toHaveCount(
    0,
  );
  await page.goto("/?auth=signedout");
  await page.getByRole("button", { name: "Forgot password?" }).click();
  await expect(
    page.getByRole("dialog", { name: "Reset your password" }),
  ).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
});

const primaryPages = ["Daily brief", "Daily records", "Period analysis", "Chat"];
const workspacePages = ["People", "Email report", "Activity"];
const adminPages = ["Data explorer", "Metric settings", "AI worker"];

for (const width of [320, 390, 768, 1024, 1280]) {
  test("header navigation and account access at " + width, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    await page.goto("/");
    await expect(
      page.getByRole("heading", { name: "Daily brief", exact: true }),
    ).toBeVisible();

    const header = page.getByRole("banner");
    const switcher = header.getByRole("button", {
      name: /Switch workspace, current Main funnel/,
    });
    const account = header.getByRole("button", {
      name: /Account and settings/,
    });
    await expect(switcher).toBeInViewport({ ratio: 1 });
    await expect(account).toBeInViewport({ ratio: 1 });
    await account.click();
    await expect(
      page.getByRole("menuitem", { name: "Sign out" }),
    ).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(account).toBeFocused();

    const menuButton = header.getByRole("button", { name: "Open navigation" });
    const menu = page.getByRole("menu");
    const assertMenuPages = async (names) => {
      for (const name of names) {
        await expect(
          menu.getByRole("menuitem", { name, exact: true }),
        ).toBeVisible();
      }
    };
    if (width < 1024) {
      await menuButton.click();
      await assertMenuPages([
        ...primaryPages,
        ...workspacePages,
        ...adminPages,
      ]);
      await expect(page.getByRole("dialog")).toHaveCount(0);
      await page.keyboard.press("Escape");
      await expect(menuButton).toBeFocused();
      await menuButton.click();
      await menu
        .getByRole("menuitem", { name: "Data explorer", exact: true })
        .click();
    } else {
      for (const name of primaryPages) {
        await expect(
          header.getByRole("button", { name, exact: true }),
        ).toBeVisible();
      }
      const workspace = header.getByRole("button", {
        name: "Workspace",
        exact: true,
      });
      await workspace.click();
      await assertMenuPages(workspacePages);
      await menu.getByRole("menuitem", { name: "People", exact: true }).click();
      await expect(
        page.getByRole("heading", { name: "People", exact: true }),
      ).toBeVisible();
      await header
        .getByRole("button", { name: "Administration", exact: true })
        .click();
      await assertMenuPages(adminPages);
      await menu
        .getByRole("menuitem", { name: "Data explorer", exact: true })
        .click();
    }

    await expect(
      page.getByRole("heading", { name: "Data explorer", exact: true }),
    ).toBeVisible();
    await expect(menu).toHaveCount(0);
    await switcher.click();
    await menu.getByRole("menuitem", { name: "Community referrals" }).click();
    await expect(
      header.getByRole("button", {
        name: /Switch workspace, current Community referrals/,
      }),
    ).toBeInViewport({ ratio: 1 });
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth - innerWidth,
      ),
    ).toBeLessThanOrEqual(1);
  });
}

for (const width of [360, 1366]) {
  test("screen layout and accessibility at " + width, async ({ page }) => {
    test.setTimeout(120000);
    await page.setViewportSize({ width, height: 900 });
    const errors = [];
    page.on("pageerror", (e) => errors.push(e.message));
    for (const view of [
      "dash",
      "records",
      "analysis",
      "events",
      "crm",
      "emailreport",
      "chat",
      "query",
      "worker",
      "custom-list",
    ]) {
      await page.goto("/?view=" + view);
      await expect(page.locator("#app-main h1").first()).toBeVisible();
      await page.evaluate(() => document.fonts.ready);
      expect(
        await page.evaluate(
          () => document.documentElement.scrollWidth - innerWidth,
        ),
        view,
      ).toBeLessThanOrEqual(1);
      const audit = await new AxeBuilder({ page })
        .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
        .analyze();
      expect
        .soft(
          audit.violations.map((v) => [
            v.id,
            v.nodes.map((n) => n.target).slice(0, 3),
          ]),
          view,
        )
        .toEqual([]);
    }
    expect(errors).toEqual([]);
  });
}
