import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";
import { fileURLToPath } from "node:url";

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  return {
    plugins: [react(), tailwindcss()],
    resolve: {
      alias: { "@": fileURLToPath(new URL("./frontend", import.meta.url)) },
    },
    root: "frontend",
    define: {
      "import.meta.env.VITE_SUPABASE_URL": JSON.stringify(
        env.SUPABASE_URL || "",
      ),
      "import.meta.env.VITE_SUPABASE_ANON_KEY": JSON.stringify(
        env.SUPABASE_ANON_KEY || "",
      ),
    },
    build: {
      outDir: "../public",
      emptyOutDir: true,
      rollupOptions: {
        output: {
          manualChunks(id) {
            if (id.includes("/node_modules/@supabase/")) return "supabase";
            if (/\/node_modules\/(react-dom|react|scheduler)\//.test(id))
              return "react";
            if (id.includes("/node_modules/@radix-ui/")) return "radix";
          },
        },
      },
    },
    server: {
      proxy: {
        ...(env.V4_COMPARISON_API_TARGET ? { "/api/ab-test/comparison-defaults": env.V4_COMPARISON_API_TARGET } : {}),
        "/api": "http://localhost:5401",
      },
    },
  };
});
