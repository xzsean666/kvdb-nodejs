# TASK-039: 彻底迁移至 Node.js 内置原生 node:sqlite 并移除 better-sqlite3

## 1. 任务背景与目标

Node.js 在 v22.13.0+ / v24+ / v26+ 中已将内置的 `node:sqlite` (`DatabaseSync`) 提升为无 flag 开箱即用的原生同步 SQLite 引擎。原先使用的第三方 `better-sqlite3` 需要面对 node-gyp C++ 原生编译、Python/编译器环境依赖、Docker/Alpine/跨平台二进制预构建失败以及 Node.js 大版本 V8 ABI 变更等维护成本。

本任务目标：
1. **驱动与缓存层全面切换为 Node 原生 `node:sqlite`**：使用 `DatabaseSync` 与 `StatementSync` 替代 `better-sqlite3`。
2. **抹平 API 差异**：
   - 封装支持顶层与嵌套 SAVEPOINT 的安全事务管理器 `runTransaction`。
   - 统一 Pragma 设置执行器。
3. **彻底清理外部依赖**：
   - 从 `package.json`（`peerDependencies`, `devDependencies`, `pnpm.onlyBuiltDependencies`）和 `tsup.config.ts` 中彻底移除 `better-sqlite3` 与 `@types/better-sqlite3`。
   - 实现 SQLite 后端 100% 零外部依赖、开箱即用。
4. **全量测试与回归验证**：
   - 适配所有针对 SQLite 的单测、多键物理索引测试、E2E 测试。
   - 确保全量自动化测试与类型检查 100% 绿灯。

---

## 2. 详细执行方案

### 2.1 依赖与工程配置改造
- `package.json`: 移除 `better-sqlite3` 相关 peerDep/devDep 与 build 许可。
- `tsup.config.ts`: 移除 `better-sqlite3` 外部依赖标记。
- `AGENTS.md` & `docs/BUILD.md`: 技术基线从 `better-sqlite3` 更新为 `node:sqlite`。

### 2.2 驱动与缓存层重构
- `src/drivers/sqlite/sqlite-driver.ts`:
  - 引入 `import { DatabaseSync, StatementSync } from "node:sqlite"`.
  - 实现 `runTransaction<T>(database: DatabaseSync, fn: () => T, mode?: "IMMEDIATE" | "DEFERRED" | "EXCLUSIVE"): T`。
  - 重写 `SqliteDriver` 的 `update`, `setMany`, `deleteMany` 以及 `SqliteSchemaTable` 的相应事务方法。
  - 将 `pragma(...)` 替换为 `exec("PRAGMA ...")`。
- `src/cache/stores/sqlite-store.ts`:
  - 静态/动态加载 `DatabaseSync`，实现缓存批量事务与 Pragma。

### 2.3 测试套件更新
- 更新 `test/unit/sqlite-multikey.test.ts`、`test/unit/maintenance.test.ts`、`test/unit/kvdb.test.ts`、`test/e2e/sqlite-file-e2e.test.ts` 等直接引用 `better-sqlite3` 类型的测试。

---

## 3. 验收标准
1. `pnpm install` 没有任何关于 `better-sqlite3` 的构建或安装行为。
2. `pnpm typecheck` 0 错误通过。
3. 全量单元测试、集成测试与 E2E 测试 100% 通过。
4. 打包产物（ESM + CJS + DTS）正常构建且无外部 sqlite 依赖残留。
