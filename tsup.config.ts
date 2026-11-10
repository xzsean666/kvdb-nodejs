import { defineConfig } from "tsup";

export default defineConfig({
  entry: ["src/index.ts"],
  format: ["esm", "cjs"],
  dts: true,
  sourcemap: true,
  clean: true,
  platform: "node",
  target: "node22",
  shims: true,
  removeNodeProtocol: false,
  external: ["node:sqlite", "mongodb", "pg", "mysql2", "ioredis"],
});
