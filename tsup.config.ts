import { defineConfig } from "tsup";

export default defineConfig({
  entry: {
    index: "src/index.ts",
    cache: "src/cache/index.ts",
    sqlite: "src/drivers/sqlite/index.ts",
    postgres: "src/drivers/postgres/index.ts",
    mysql: "src/drivers/mysql/index.ts",
    mongodb: "src/drivers/mongodb/index.ts",
    redis: "src/drivers/redis/index.ts",
    queue: "src/queue/index.ts",
    decorators: "src/decorators/index.ts",
  },
  format: ["esm", "cjs"],
  dts: true,
  sourcemap: true,
  clean: true,
  splitting: true,
  platform: "node",
  target: "node22",
  shims: true,
  removeNodeProtocol: false,
  external: ["node:sqlite", "mongodb", "pg", "mysql2", "ioredis"],
});
