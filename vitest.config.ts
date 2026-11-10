import { defineConfig } from "vitest/config";

const nodeSqlitePlugin = {
  name: "node-sqlite-loader",
  resolveId(id: string) {
    if (id === "node:sqlite" || id === "sqlite") {
      return "\0node:sqlite";
    }
  },
  load(id: string) {
    if (id === "\0node:sqlite") {
      return `
        import { createRequire } from "node:module";
        const require = createRequire(import.meta.url);
        const sqlite = require("node:sqlite");
        export const DatabaseSync = sqlite.DatabaseSync;
        export const StatementSync = sqlite.StatementSync;
        export const Session = sqlite.Session;
        export const constants = sqlite.constants;
        export const backup = sqlite.backup;
        export default sqlite;
      `;
    }
  },
};

export default defineConfig({
  plugins: [nodeSqlitePlugin],
  test: {
    include: ["test/**/*.test.ts"],
    environment: "node",
  },
});
