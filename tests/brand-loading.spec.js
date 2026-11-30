import { readFileSync } from "node:fs";
import { expect, test } from "@playwright/test";

const primaryMark = readFileSync(
  new URL("../frontend/assets/viva-medical-symbol-primary.svg", import.meta.url),
  "utf8",
);

async function expectPrimaryMark(locator) {
  const { actual, expected } = await locator.evaluate(async (element, source) => {
    const parse = (svg) => new DOMParser().parseFromString(svg, "image/svg+xml");
    function shape(svg) {
      return [...svg.querySelectorAll("path")].map((path) => ({
        geometry: path.getAttribute("d"),
        fill: path.getAttribute("fill"),
      }));
    }
    if (element.matches("img")) await element.decode();
    const drawn = element.matches("svg")
      ? element
      : parse(await (await fetch(element.currentSrc || element.href)).text());
    return { actual: shape(drawn), expected: shape(parse(source)) };
  }, primaryMark);
  expect(actual.map(({ fill }) => fill)).toEqual(["#315FD1", "#243047"]);
  expect(actual).toEqual(expected);
}

test("the workspace, sign-in screen and favicon use the two-tone Soft Fold", async ({
  page,
}) => {
  await page.goto("/");
  const home = page.getByRole("button", { name: "Shumard Analytics home" });
  await expect(home).toBeVisible();
  await expectPrimaryMark(home.locator("img"));
  await expectPrimaryMark(page.locator('link[rel="icon"]'));

  await page.goto("/?auth=signedout");
  await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();
  await expectPrimaryMark(page.locator(".v4-access header img"));
});

for (const reducedMotion of ["no-preference", "reduce"]) {
  test("the branded entrance covers first paint and startup with motion set to " + reducedMotion, async ({ page }) => {
    await page.emulateMedia({ reducedMotion });
    let startScripts, releaseAccount;
    const scriptGate = new Promise(resolve => { startScripts = resolve; });
    const accountGate = new Promise(resolve => { releaseAccount = resolve; });
    await page.route("**/*", async route => {
      const request = route.request();
      if (request.resourceType() === "script") await scriptGate;
      if (new URL(request.url()).pathname === "/api/me") await accountGate;
      await route.continue();
    });

    const launch = page.locator("#workspace-launch");
    try {
      await page.goto("/", { waitUntil: "commit" });
      await expect(launch).toHaveRole("status");
      await expect(launch).toContainText("Loading workspace");
      await expect(launch).toBeVisible();

      const ribbons = launch.locator("svg use");
      await expect(ribbons).toHaveCount(2);
      await expect.poll(() => ribbons.evaluateAll(uses => uses.map(use => {
        const bounds = use.getBBox();
        return bounds.width > 0 && bounds.height > 0;
      }))).toEqual([true, true]);
      const fragments = await ribbons.evaluateAll(uses => uses.map(use =>
        new URL(use.href.baseVal, document.baseURI).hash
      ));
      expect(fragments).toEqual(["#ribbon-1", "#ribbon-2"]);

      const animationNames = await ribbons.evaluateAll(uses =>
        uses.map(use => getComputedStyle(use).animationName)
      );
      const trackMotion = await launch.locator(".brand-wait-track").evaluate(track =>
        getComputedStyle(track, "::after").animationName
      );
      for (const name of [...animationNames, trackMotion]) {
        if (reducedMotion === "reduce") expect(name).toBe("none");
        else expect(name).not.toBe("none");
      }

      const accountRequested = page.waitForRequest("**/api/me");
      startScripts();
      await accountRequested;
      await expect(launch).toBeVisible();
      await expect(page.getByRole("status").filter({ hasText: "Loading workspace" })).toHaveCount(1);
    } finally {
      startScripts();
      releaseAccount();
    }
    await expect(page.getByRole("heading", { name: "Overview", exact: true })).toBeVisible();
    await expect(launch).toBeHidden();
  });
}
