import { expect, test } from "@playwright/test";

const saved = {
  id: "chat-saved",
  title: "Yesterday’s attendance",
  messages: [{ role: "assistant", content: "Attendance increased on Monday." }],
  updated_at: "2026-10-01T12:00:00.000Z",
};
const worker = { ...saved, id: "work-saved", title: "Recorded a sale" };

async function mockConversations(page) {
  const records = new Map([saved, worker].map((chat) => [chat.id, chat]));
  await page.route("**/api/insights/conversations", (route) => {
    const data =
      route.request().headers()["x-funnel"] === "analytics"
        ? [...records.values()]
        : [];
    return route.fulfill({ json: { data } });
  });
  await page.route("**/api/insights/conversations/*", (route) => {
    const request = route.request();
    const id = new URL(request.url()).pathname.split("/").pop();
    if (request.method() === "PUT") {
      records.set(id, {
        ...request.postDataJSON(),
        id,
        updated_at: new Date().toISOString(),
      });
    }
    if (request.method() === "DELETE") records.delete(id);
    return route.fulfill({ json: { data: records.get(id) } });
  });
  return records;
}

for (const width of [320, 390, 1024, 1366]) {
  test(
    "floating insights and Chat navigation at " + width,
    async ({ page }) => {
      await page.setViewportSize({ width, height: 812 });
      await page.goto("/?role=viewer");
      const quick = page.getByRole("button", { name: "Quick insights" });
      await expect(quick).toBeInViewport({ ratio: 1 });
      await expect(
        page
          .getByRole("banner")
          .getByRole("button", { name: "Quick insights" }),
      ).toHaveCount(0);
      const bounds = await quick.boundingBox();
      expect(bounds.width).toBeGreaterThanOrEqual(44);
      expect(bounds.height).toBeGreaterThanOrEqual(44);
      expect(width - bounds.x - bounds.width).toBeLessThanOrEqual(32);
      expect(812 - bounds.y - bounds.height).toBeLessThanOrEqual(32);
      await quick.click();
      const sheet = page.getByRole("dialog", {
        name: "Quick insights",
        exact: true,
      });
      await expect(
        sheet.getByRole("button", { name: "Open in Chat" }),
      ).toBeInViewport({ ratio: 1 });
      await page.keyboard.press("Escape");
      await expect(quick).toBeFocused();
      if (width < 1024) {
        await page.getByRole("button", { name: "Open navigation" }).click();
        await page.getByRole("menuitem", { name: "Chat", exact: true }).click();
      } else {
        await page
          .getByRole("navigation")
          .getByRole("button", { name: "Chat", exact: true })
          .click();
      }
      await expect(
        page.getByRole("heading", { name: "Chat", exact: true }),
      ).toBeVisible();
      await expect(quick).toHaveCount(0);
      await expect(page).toHaveURL(/view=chat/);
      expect(
        await page.evaluate(
          () => document.documentElement.scrollWidth - innerWidth,
        ),
      ).toBeLessThanOrEqual(1);
    },
  );
}

test("expanding quick insights preserves history, an in-flight reply, and the next draft", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const records = await mockConversations(page);
  let releaseReply;
  const gate = new Promise((resolve) => {
    releaseReply = resolve;
  });
  let sends = 0;
  await page.route("**/api/insights/chat", async (route) => {
    sends++;
    expect(route.request().headers()["x-funnel"]).toBe("analytics");
    expect(route.request().postDataJSON().messages).toEqual([
      ...saved.messages,
      { role: "user", content: "Compare registrations." },
    ]);
    await gate;
    await route.fulfill({
      json: { reply: "Registrations increased by twelve." },
    });
  });
  await page.goto("/");
  await page.getByRole("button", { name: "Quick insights" }).click();
  const sheet = page.getByRole("dialog", {
    name: "Quick insights",
    exact: true,
  });
  await sheet
    .getByRole("button", { name: "Open conversation history" })
    .click();
  await expect(sheet.getByText(worker.title)).toHaveCount(0);
  await sheet.getByRole("button", { name: /^Yesterday’s attendance/ }).click();
  await expect(sheet.getByRole("log")).toContainText(saved.messages[0].content);
  const input = page.getByRole("textbox", { name: "Message Funnel AI" });
  await input.fill("Compare registrations.");
  await sheet.getByRole("button", { name: "Send message" }).click();
  await expect.poll(() => sends).toBe(1);
  await input.fill("Draft for the next question.");
  await sheet.getByRole("button", { name: "Open in Chat" }).click();
  await expect(
    page.getByRole("heading", { name: "Chat", exact: true }),
  ).toBeVisible();
  await expect(input).toHaveValue("Draft for the next question.");
  await expect(page.getByRole("log")).toContainText("Compare registrations.");
  releaseReply();
  await expect(page.getByRole("log")).toContainText(
    "Registrations increased by twelve.",
  );
  await expect.poll(() => records.get(saved.id).messages.length).toBe(3);
  await page.reload();
  await expect(page.getByRole("log")).toContainText(
    "Registrations increased by twelve.",
  );
  await expect(input).toHaveValue("Draft for the next question.");
  expect(sends).toBe(1);
});

test("legacy links resolve to Chat, with isolated worker and workspace state", async ({
  page,
}) => {
  await mockConversations(page);
  await page.goto("/?view=insights");
  await expect(page).toHaveURL(/\?view=chat$/);
  const input = page.getByRole("textbox", { name: "Message Funnel AI" });
  await input.fill("Private main funnel draft");
  await page.goto("/?view=worker");
  await expect(
    page.getByRole("textbox", { name: "Message Worker AI" }),
  ).toHaveValue("");
  await expect(
    page.getByRole("button", { name: "Quick insights" }),
  ).toHaveCount(0);
  await page.getByRole("button", { name: "Open conversation history" }).click();
  const history = page.getByRole("dialog", { name: "Conversation history" });
  await expect(history.getByText(worker.title)).toBeVisible();
  await expect(history.getByText(saved.title)).toHaveCount(0);
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Chat", exact: true }).click();
  await expect(input).toHaveValue("Private main funnel draft");
  await page.getByRole("button", { name: /Switch workspace/ }).click();
  await page.getByRole("menuitem", { name: "Community referrals" }).click();
  await expect(input).toHaveValue("");
  await page
    .getByRole("button", {
      name: "Switch workspace, current Community referrals",
    })
    .click();
  await page.getByRole("menuitem", { name: "Main funnel" }).click();
  await expect(input).toHaveValue("Private main funnel draft");
});

test("desktop history stays alongside Chat, switches threads and keeps their drafts separate", async ({
  page,
}) => {
  const records = await mockConversations(page);
  const second = {
    ...saved,
    id: "chat-traffic",
    title: "Traffic by source",
    messages: [
      {
        role: "assistant",
        content: "Paid traffic accounted for half of visits.",
      },
    ],
  };
  records.set(second.id, second);
  await page.goto("/?view=chat");
  const sidebar = page.getByRole("complementary", {
    name: "Conversation history",
  });
  await expect(sidebar).toBeVisible();
  const search = sidebar.getByRole("searchbox");
  const firstRow = sidebar.getByRole("button", {
    name: /^Yesterday’s attendance/,
  });
  const secondRow = sidebar.getByRole("button", { name: /^Traffic by source/ });
  await expect(sidebar.getByText(worker.title)).toHaveCount(0);
  await expect(
    page.getByRole("button", { name: "Open conversation history" }),
  ).not.toBeVisible();
  await search.fill("traffic");
  await expect(firstRow).toHaveCount(0);
  await secondRow.click();
  await expect(secondRow).toHaveAttribute("aria-current", "true");
  await expect(page.getByRole("log")).toContainText(second.messages[0].content);
  const input = page.getByRole("textbox", { name: "Message Funnel AI" });
  await input.fill("Which traffic sources changed?");
  await search.fill("");
  await firstRow.click();
  await expect(page.getByRole("log")).toContainText(saved.messages[0].content);
  await expect(input).toHaveValue("");
  await secondRow.click();
  await expect(input).toHaveValue("Which traffic sources changed?");
  const side = await sidebar.boundingBox();
  const composer = await input.boundingBox();
  expect(side.x + side.width).toBeLessThan(composer.x);
  await sidebar
    .getByRole("button", { name: "Delete Traffic by source", exact: true })
    .click();
  await sidebar.getByRole("button", { name: "Cancel" }).click();
  await expect(secondRow).toBeVisible();
  await sidebar
    .getByRole("button", { name: "Delete Traffic by source", exact: true })
    .click();
  await sidebar.getByRole("button", { name: "Delete", exact: true }).click();
  await expect(secondRow).toHaveCount(0);
  await expect.poll(() => records.has(second.id)).toBe(false);
  await expect(sidebar).toBeVisible();
});

test("phone Chat opens history on the left and returns to a full-width conversation", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockConversations(page);
  await page.goto("/?view=chat");
  const trigger = page.getByRole("button", {
    name: "Open conversation history",
  });
  await trigger.click();
  const drawer = page.getByRole("dialog", { name: "Conversation history" });
  await expect(drawer).toBeInViewport({ ratio: 1 });
  await expect
    .poll(async () => Math.round((await drawer.boundingBox()).x))
    .toBe(0);
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await trigger.click();
  await drawer.getByRole("button", { name: /^Yesterday’s attendance/ }).click();
  await expect(drawer).toHaveCount(0);
  await expect(page.getByRole("log")).toContainText(saved.messages[0].content);
  await expect(trigger).toBeFocused();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(
    390,
  );
});

test("failed or slow history loads cannot send against a previous transcript", async ({
  page,
}) => {
  const records = await mockConversations(page);
  const next = { ...saved, id: "chat-next", title: "Weekly review" };
  records.set(next.id, next);
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  let attempts = 0;
  await page.route("**/api/insights/conversations/chat-next", async (route) => {
    attempts++;
    if (attempts === 1) {
      await gate;
      await route.fulfill({
        status: 503,
        json: { error: "Temporarily unavailable" },
      });
      return;
    }
    await route.fulfill({
      json: {
        data: {
          ...next,
          messages: [{ role: "assistant", content: "This week's results." }],
        },
      },
    });
  });
  await page.goto("/?view=chat");
  const sidebar = page.getByRole("complementary", {
    name: "Conversation history",
  });
  await sidebar
    .getByRole("button", { name: /^Yesterday’s attendance/ })
    .click();
  await expect(page.getByRole("log")).toContainText(saved.messages[0].content);
  await sidebar.getByRole("button", { name: /^Weekly review/ }).click();
  await expect(
    page.getByText("Loading conversation…", { exact: true }),
  ).toBeVisible();
  await expect(page.getByText(saved.messages[0].content)).toHaveCount(0);
  await expect(
    page.getByRole("button", { name: "Send message" }),
  ).not.toBeVisible();
  release();
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(page.getByRole("log")).toContainText("This week's results.");
});

test("a failed history request can be retried from the sidebar", async ({
  page,
}) => {
  let available = false;
  await page.route("**/api/insights/conversations", (route) =>
    route.fulfill(
      available
        ? { json: { data: [saved] } }
        : { status: 503, json: { error: "Unavailable" } },
    ),
  );
  await page.goto("/?view=chat");
  const history = page.getByRole("complementary", {
    name: "Conversation history",
  });
  await expect(history.getByRole("alert")).toContainText(
    "Conversation history could not be loaded",
  );
  await expect(history.getByText("No conversations yet.")).toHaveCount(0);
  available = true;
  await history.getByRole("button", { name: "Retry history" }).click();
  await expect(
    history.getByRole("button", { name: /^Yesterday’s attendance/ }),
  ).toBeVisible();
});
