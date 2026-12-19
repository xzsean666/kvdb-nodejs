// Shared async savepoint and registered schema-table purge helpers for SQL drivers.

let asyncSavepointSeq = 0;

/**
 * Per-frame async mutex for serializing sibling SAVEPOINT operations on a shared
 * SQL connection while allowing re-entrant nested transactions to run on a child frame
 * without deadlocking against their enclosing frame.
 */
export class SavepointQueue {
  private chain: Promise<void> = Promise.resolve();

  run<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.chain.then(fn, fn);
    this.chain = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  }
}

/**
 * Execute `fn` inside a uniquely named SQL SAVEPOINT, releasing on success and
 * rolling back + releasing (ignoring secondary errors on aborted transactions) on failure.
 */
export async function runWithAsyncSavepoint<T>(
  execQuery: (sql: string) => Promise<unknown>,
  prefix: string,
  fn: () => Promise<T>,
): Promise<T> {
  const savepoint = `${prefix}_${++asyncSavepointSeq}`;
  await execQuery(`SAVEPOINT ${savepoint}`);
  try {
    const result = await fn();
    await execQuery(`RELEASE SAVEPOINT ${savepoint}`);
    return result;
  } catch (err) {
    await execQuery(`ROLLBACK TO SAVEPOINT ${savepoint}`).catch(() => {});
    await execQuery(`RELEASE SAVEPOINT ${savepoint}`).catch(() => {});
    throw err;
  }
}

export interface PurgeRegisteredSqlTablesOptions {
  mainTable: string;
  deleteFromTable: (tableName: string, now: number) => Promise<number>;
  hasRegistry?: () => Promise<boolean>;
  listRegisteredTables: () => Promise<Array<string | undefined>>;
  resolvePhysicalName: (logicalName: string) => string;
  isMissingTable: (err: unknown) => boolean;
  now?: number;
}

/**
 * Delete expired rows from the main KV table and every registered schema table,
 * tolerating missing-table errors according to `isMissingTable` and summing counts.
 */
export async function purgeRegisteredSqlTables(
  options: PurgeRegisteredSqlTablesOptions,
): Promise<number> {
  const now = options.now ?? Date.now();
  let total = await options.deleteFromTable(options.mainTable, now);
  try {
    const exists = options.hasRegistry ? await options.hasRegistry() : true;
    if (exists) {
      const logicalNames = await options.listRegisteredTables();
      for (const logicalName of logicalNames) {
        if (!logicalName) continue;
        const physicalTable = options.resolvePhysicalName(logicalName);
        try {
          total += await options.deleteFromTable(physicalTable, now);
        } catch (err) {
          if (!options.isMissingTable(err)) throw err;
        }
      }
    }
  } catch (err) {
    if (!options.isMissingTable(err)) throw err;
  }
  return total;
}

export interface PurgeRegisteredSyncSqlTablesOptions {
  mainTable: string;
  deleteFromTable: (tableName: string, now: number) => number;
  hasRegistry?: () => boolean;
  listRegisteredTables: () => Array<string | undefined>;
  resolvePhysicalName: (logicalName: string) => string;
  isMissingTable: (err: unknown) => boolean;
  now?: number;
}

/**
 * Synchronous variant of `purgeRegisteredSqlTables` for in-process drivers (SQLite).
 */
export function purgeRegisteredSyncSqlTables(
  options: PurgeRegisteredSyncSqlTablesOptions,
): number {
  const now = options.now ?? Date.now();
  let total = options.deleteFromTable(options.mainTable, now);
  try {
    const exists = options.hasRegistry ? options.hasRegistry() : true;
    if (exists) {
      const logicalNames = options.listRegisteredTables();
      for (const logicalName of logicalNames) {
        if (!logicalName) continue;
        const physicalTable = options.resolvePhysicalName(logicalName);
        try {
          total += options.deleteFromTable(physicalTable, now);
        } catch (err) {
          if (!options.isMissingTable(err)) throw err;
        }
      }
    }
  } catch (err) {
    if (!options.isMissingTable(err)) throw err;
  }
  return total;
}
