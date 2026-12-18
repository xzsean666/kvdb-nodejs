// Example 27: Production DX & Ergonomics (KVDB.open, await using, defineSchema, Singleflight, Paginate)
//
// Run:  npx tsx examples/27-production-dx-ergonomics.ts

import { KVDB, defineSchema, isKvdbError } from "../src/index.js";

const userSchema = defineSchema({
  keys: {
    role: { type: "string", index: true },
    active: { type: "boolean", default: true },
    city: { type: "string", path: "profile.city", nullable: true, index: true },
  },
});

async function main() {
  // 1. Open directly via URL + `await using` automatic disposal
  await using db = KVDB.open(process.env.DATABASE_URL ?? "sqlite::memory:", {
    cache: { driver: "memory" },
    slowQueryMs: 50,
    onSlowQuery: (info) => {
      console.log(`[SlowOp] ${info.namespace}.${info.operation} took ${info.durationMs}ms`);
    },
  });

  const users = db.schemaTable<{
    name: string;
    role: string;
    active: boolean;
    score: number;
    profile?: { city: string };
  }>("users", userSchema);

  // 2. Insert & atomic insert-if-absent — search keys are extracted automatically from `value`!
  await users.setIfAbsent("u1", { name: "Alice", role: "admin", active: true, score: 10, profile: { city: "Shanghai" } });
  await users.setIfAbsent("u2", { name: "Bob", role: "member", active: true, score: 25, profile: { city: "Beijing" } });
  await users.setIfAbsent("u3", { name: "Carol", role: "member", active: true, score: 40, profile: { city: "Shenzhen" } });
  await users.patch("u1", { score: 15, role: "superadmin" });

  // insert() auto-generates a UUID primary key and syncs search keys automatically
  const dynamicUser = await users.insert({
    name: "Dave",
    role: "guest",
    active: true,
    score: 5,
    profile: { city: "Hangzhou" },
  });
  console.log("Inserted dynamic key:", dynamicUser.key, dynamicUser.columns);

  // 3. Singleflight cache-through read & findOne
  const topMember = await users.findOne({
    where: { role: "member" },
    sort: [{ path: "score", direction: "desc", type: "number" }],
  });
  console.log("Top member:", topMember?.key, topMember?.value);

  const settings = db.table<{ theme: string }>("settings");
  const cfg = await settings.getOrSet("ui", async () => ({ theme: "dark" }));
  console.log("Config via getOrSet:", cfg);

  // 4. Structured pagination & error guard
  const page1 = await users.paginate({ page: 1, pageSize: 2 });
  console.log("Page 1:", { total: page1.total, totalPages: page1.totalPages, keys: page1.items.map((i) => i.key) });

  try {
    await users.getOrThrow("missing-user");
  } catch (err) {
    if (isKvdbError(err, "NOT_FOUND")) {
      console.log("Caught typed NOT_FOUND error:", err.message);
    }
  }

  // 5. Inspect runtime capabilities & stats
  console.log("Stats:", {
    provider: db.stats().provider,
    tables: db.stats().tables.map((t) => t.name),
    capabilities: db.capabilities(),
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
