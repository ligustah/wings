import { createHash } from "node:crypto";
import { globSync, readFileSync } from "node:fs";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin } from "vite";

// `npm run dev` proxies the API to a coordinator started with -ui; WINGS_UI
// names it when it is not on the usual address.
const coordinator = process.env.WINGS_UI ?? "http://127.0.0.1:8080";

/**
 * sourceHash leaves a hash of what was built beside it, for the Go test that
 * fails when the committed build is not of the committed sources.
 */
function sourceHash(): Plugin {
  return {
    name: "source-hash",
    generateBundle() {
      const files = ["index.html", "package-lock.json", "vite.config.ts", ...globSync("src/**/*.{ts,tsx,css}")];
      const hash = createHash("sha256");
      for (const file of files.map((f) => f.replaceAll("\\", "/")).sort()) {
        hash.update(`${file}\n`).update(readFileSync(file));
      }
      this.emitFile({ type: "asset", fileName: "source.sha256", source: hash.digest("hex") });
    },
  };
}

export default defineConfig({
  base: "./",
  plugins: [react(), sourceHash()],
  server: { proxy: { "/api": coordinator } },
  build: {
    rollupOptions: {
      output: {
        entryFileNames: "app.js",
        assetFileNames: "app[extname]",
        comments: { legal: true },
      },
    },
  },
});
