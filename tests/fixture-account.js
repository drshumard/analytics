export const fixtureHeaders = (account, funnel = "analytics") => ({
  authorization: "Bearer local-design-preview-preferences-" + account,
  "x-funnel": funnel,
});

export async function useFixtureAccount(page, account) {
  await page.route(/\/api\/me(?:\/preferences)?$/, route => route.continue({
    headers: { ...route.request().headers(), authorization: fixtureHeaders(account).authorization },
  }));
}
