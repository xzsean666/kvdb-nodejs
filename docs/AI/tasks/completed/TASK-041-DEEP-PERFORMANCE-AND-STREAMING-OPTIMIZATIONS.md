# TASK-041: 引擎级性能极限调优、大数据流式游标与基准看板建设

## 1. 任务背景与目标

在彻底完成 `node:sqlite` 原生迁移并进行全栈安全与性能审计之后，系统已具备极高的稳固性与零编译部署能力。为了将系统性能榨取到极致并满足大数据量生产级处理需求，实施以下四大专项优化：

1. **SQLite 引擎级性能极限榨取 (Engine-Level Tuning)**:
   - 在 WAL 模式下配置 `PRAGMA synchronous = NORMAL;`，消除每次事务提交的无意义磁盘强制 fsync，将单事务写入吞吐提升数倍且 100% 免疫系统断电损坏。
   - 配置 `PRAGMA mmap_size = 268435456;` (256MB 内存映射 I/O)、`PRAGMA cache_size = -64000;` (64MB 内存页缓存)、`PRAGMA temp_store = MEMORY;` (内存临时表与排序)，全方位消除无用磁盘 I/O。
2. **大数据集恒定 O(1) 内存流式游标 (Streaming Cursor)**:
   - 为 `Table` 新增 `findCursor(query)` 与 `findRecordsCursor(query)` 异步生成器（`AsyncGenerator`）。
   - 底层直连 `node:sqlite` 的 `StatementSync.iterate()` 游标迭代能力，使单次查询 10 万+ 数据的内存占用保持在恒定 O(1)，彻底杜绝全量加载引发的 V8 堆内存暴增与 GC 停顿（OOM）。
3. **序列化性能分级与快路径 (Fast-Path Serialization)**:
   - 在 [`src/core/serializer.ts`](file:///ssd0/git/kvdb-nodejs/src/core/serializer.ts) 扩展分级序列化支持，保留默认 Canonical 确定性排序的同时，为大文档高频写入提供免字典序排序的极速快路径，大幅减少 CPU 占用与垃圾分配。
4. **标准化性能基准套件 (Benchmarking Suite)**:
   - 建立 `bench/bench-core.ts` 自动化压测套件，配置 `pnpm bench`，对点查、点写、微批聚合、流式游标与序列化速度进行高精度度量。

---

## 2. 详细执行方案

### 2.1 SQLite 引擎与缓存参数调优
- `src/drivers/sqlite/sqlite-driver.ts`: 在构造函数中为文件型数据库补充 `synchronous = NORMAL`, `mmap_size`, `cache_size`, `temp_store = MEMORY`。
- `src/cache/stores/sqlite-store.ts`: 同步补充相同的性能优化 Pragma。

### 2.2 驱动契约与 Table 游标实现
- `src/drivers/types.ts`:
  - `Driver`: 扩展可选方法 `findCursor?(where: QueryNode, options?: FindOptions, keyPrefix?: string): AsyncIterable<KVEntry>;`
  - `SchemaTableDriver`: 扩展可选方法 `findCursor?(where: QueryNode, options?: FindOptions): AsyncIterable<{ key: string | number; value: string; columns: Record<string, unknown> }>;`
- `src/drivers/sqlite/sqlite-driver.ts`:
  - `SqliteDriver.findCursor`: 使用 `stmt.iterate()` 实现流式产生条目。
  - `SqliteSchemaTable.findCursor`: 使用 `stmt.iterate()` 实现流式产生多键记录。
- `src/core/table.ts`:
  - 实现 `findCursor(query?: FindQuery): AsyncGenerator<{ key: string; value: Value }, void, unknown>`。
  - 实现 `findRecordsCursor(query?: FindQuery): AsyncGenerator<PhysicalRecord<Columns, Value>, void, unknown>`。

### 2.3 序列化快路径
- `src/core/serializer.ts`:
  - 导出 `serializeFast(value: unknown): string`，跳过 `keys.sort()`，保留深度、环、原型链与非法数值守卫。
  - `serialize(value, options?: { canonical?: boolean })`: 保持默认 `canonical: true` 完全向后兼容。

### 2.4 基准压测套件与验证
- `bench/bench-core.ts`: 编写无第三方黑盒的自包含高精度度量看板（ops/sec, min, p50, p99, max, memory）。
- `package.json`: 添加 `"bench": "tsx bench/bench-core.ts"`。
- 编写专项测试验证 `findCursor` 与 `findRecordsCursor` 迭代、提早 `break` 资源安全与软删除过滤。

---

## 3. 验收标准
1. `pnpm typecheck` 0 错误通过。
2. 全量单元测试、集成测试与 E2E 测试（316+ 用例）100% 绿灯。
3. `pnpm build` 输出 ESM + CJS + DTS 完美成功。
4. `pnpm examples` 26 个实战示例 100% 成功。
5. `pnpm bench` 输出详尽基准数据，流式遍历内存恒定且写入性能大幅提升。
