import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { isIPv4 } from "node:net";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";
import { createServer } from "vite";
import { previewApi } from "./fixtures.mjs";

const directory = dirname(fileURLToPath(import.meta.url));
const project = resolve(directory, "../..");
const root = join(project, "frontend");
const port = Number(process.env.DESIGN_PREVIEW_PORT ?? 5434);
if (!Number.isInteger(port) || port < 1 || port > 65535) {
  throw new Error("DESIGN_PREVIEW_PORT must be an integer between 1 and 65535.");
}

const lanIP = process.env.DESIGN_PREVIEW_LAN_IP;
if (lanIP && !isIPv4(lanIP)) throw new Error("DESIGN_PREVIEW_LAN_IP must be an IPv4 address.");
const host = lanIP ? "0.0.0.0" : "127.0.0.1";
const websocketOrigins = ["127.0.0.1", "localhost", ...(lanIP ? [lanIP] : [])]
  .map(address => `ws://${address}:${port}`).join(" ");
const workDir = mkdtempSync(join(tmpdir(), "shumard-preview-"));
process.once("exit", () => rmSync(workDir, { recursive: true, force: true }));

// Keep the project's ordinary Vite configuration, API proxy and .env out of this preview.
const server = await createServer({
  configFile: false,
  envFile: false,
  envDir: workDir,
  envPrefix: "DESIGN_PREVIEW_PUBLIC_",
  root,
  cacheDir: join(workDir, "cache"),
  resolve: { alias: { "@supabase/supabase-js": join(directory, "auth.js"), "@": root } },
  define: {
    "import.meta.env.VITE_SAMPLE_WORKSPACE": "true",
    "import.meta.env.VITE_SUPABASE_URL": "window.location.origin",
    "import.meta.env.VITE_SUPABASE_ANON_KEY": JSON.stringify("synthetic-preview"),
  },
  plugins: [
    react(), tailwindcss(),
    {
      name: "local-design-preview",
      configureServer(vite) { vite.middlewares.use(previewApi); },
    },
  ],
  server: {
    host,
    port,
    strictPort: true,
    fs: { allow: [root, directory, workDir, realpathSync(join(project, "node_modules"))] },
    headers: {
      "Content-Security-Policy": `connect-src 'self' ${websocketOrigins}; form-action 'self'; frame-src 'self'`,
    },
  },
});

await server.listen();
server.printUrls();
