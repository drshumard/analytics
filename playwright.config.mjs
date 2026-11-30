import { defineConfig } from "@playwright/test";

const port = 5444;
export default defineConfig({
  testDir: "./tests",
  workers: 3,
  use: {
    baseURL: "http://127.0.0.1:" + port,
    channel: process.env.PLAYWRIGHT_CHANNEL || undefined,
    viewport: { width: 1366, height: 900 },
  },
  webServer: {
    command: "npm run dev:design",
    env: { DESIGN_PREVIEW_PORT: String(port), DESIGN_PREVIEW_RETURNING_USERS: "true" },
    url: "http://127.0.0.1:" + port,
    reuseExistingServer: false,
  },
});
