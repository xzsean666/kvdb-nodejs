# TASK-037: Node.js 26 生态升级与生产审计优化全量落地

> 状态：**DONE**  
> 归属里程碑：M3+ (生产就绪与生态演进)  
> 责任文件范围：`package.json`, `AGENTS.md`, `docs/AI/DECISIONS.md`, `src/core/table.ts`, `src/pubsub/pubsub.ts`, `src/blob/blob.ts`, `src/blob/types.ts`, `test/unit/node26-and-audit-optimizations.test.ts`

---

## 1. 目标与背景

随着 Node.js 26.12+ 发布，V8 引擎底层 API 重构（如 `GetPrototype` 升级为 `GetPrototypeV2`），导致早期 `better-sqlite3` 11.x 在编译与加载时出现符号未定义错误。同时，通过生产环境深入审计，识别出 3 项高可用与安全防御优化点：
1. 跨实例 Pub/Sub 轮询查询事件表缺少物理索引，每 50ms 轮询导致数据库全表扫描。
2. `Table.increment` 在深层路径更新时缺乏属性字符白名单与防原型污染校验。
3. `BlobStorage` 缺乏单文件上限保护，可能受到超大文件 DoS 攻击。

---

## 2. 交付与修改内容

1. **Node.js 26 原生依赖升级 (`package.json`, `AGENTS.md`, `docs/AI/DECISIONS.md`)**:
   - `better-sqlite3` 升级至 `^13.0.3`。
   - `pnpm.onlyBuiltDependencies` 加入 `"better-sqlite3"`。
2. **Pub/Sub 跨实例轮询 B-Tree 物理索引优化 (`src/pubsub/pubsub.ts`)**:
   - `ensurePolling()` 自动为内部事件表的 `timestamp` 字段创建物理索引。
3. **`Table.increment` 属性路径白名单与防原型污染加固 (`src/core/table.ts`)**:
   - 校验路径字符白名单 `/^[A-Za-z0-9_$-]+$/`，彻底拦截 `__proto__`, `constructor`, `prototype`。
4. **Chunked Blob 100MB 单包上限与 DoS 防护 (`src/blob/blob.ts`, `src/blob/types.ts`)**:
   - `BlobOptions` 增加 `maxBlobSize?: number`，默认 100MB 上限防御。
5. **单元测试 (`test/unit/node26-and-audit-optimizations.test.ts`)**:
   - 覆盖 4 个维度的 7 项测试，全部绿灯。

---

## 3. 验收标准

- `pnpm test` 311 项测试 100% 通过。
- `pnpm examples` 26 个示例 100% 通过。
- `pnpm typecheck` 与 `pnpm build` 正常。
