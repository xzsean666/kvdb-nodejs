// Lightweight zero-dependency 5-field Cron parser and matcher
import { KvdbConfigError } from "../core/errors.js";

const PREDEFINED_CRON_ALIASES = new Map<string, string>([
  ["@yearly", "0 0 1 1 *"],
  ["@annually", "0 0 1 1 *"],
  ["@monthly", "0 0 1 * *"],
  ["@weekly", "0 0 * * 0"],
  ["@daily", "0 0 * * *"],
  ["@midnight", "0 0 * * *"],
  ["@hourly", "0 * * * *"],
]);

interface ParsedCron {
  minutes: Set<number>;
  hours: Set<number>;
  daysOfMonth: Set<number>;
  months: Set<number>;
  daysOfWeek: Set<number>;
  domWildcard: boolean;
  dowWildcard: boolean;
}

const STRICT_INT = /^\d+$/;

function parseStrictInt(raw: string): number {
  if (!STRICT_INT.test(raw)) return Number.NaN;
  return Number.parseInt(raw, 10);
}

function parseField(field: string, min: number, max: number): Set<number> {
  const result = new Set<number>();
  const parts = field.split(",");

  for (const part of parts) {
    if (part === "*") {
      for (let i = min; i <= max; i++) result.add(i);
    } else if (part.startsWith("*/")) {
      const step = parseStrictInt(part.slice(2));
      if (Number.isNaN(step) || step <= 0) {
        throw new KvdbConfigError(`Invalid cron step: "${part}"`);
      }
      for (let i = min; i <= max; i += step) result.add(i);
    } else if (part.includes("-")) {
      const slashParts = part.split("/");
      if (slashParts.length > 2) {
        throw new KvdbConfigError(`Invalid cron range: "${part}"`);
      }
      const rangePart = slashParts[0]!;
      const stepPart = slashParts[1];
      const rangeBounds = rangePart.split("-");
      if (rangeBounds.length !== 2) {
        throw new KvdbConfigError(`Invalid cron range: "${part}"`);
      }

      const start = parseStrictInt(rangeBounds[0]!);
      const end = parseStrictInt(rangeBounds[1]!);
      const step = stepPart !== undefined ? parseStrictInt(stepPart) : 1;

      if (
        Number.isNaN(start) ||
        Number.isNaN(end) ||
        Number.isNaN(step) ||
        step <= 0 ||
        start > end ||
        start < min ||
        end > max
      ) {
        throw new KvdbConfigError(`Invalid cron range: "${part}"`);
      }
      for (let i = start; i <= end; i += step) {
        result.add(i);
      }
    } else {
      const num = parseStrictInt(part);
      if (Number.isNaN(num) || num < min || num > max) {
        throw new KvdbConfigError(`Invalid cron value: "${part}" (must be ${min}-${max})`);
      }
      result.add(num);
    }
  }

  if (result.size === 0) {
    throw new KvdbConfigError(`Cron field matched no values: "${field}"`);
  }

  return result;
}

export function parseCronExpression(expression: string): ParsedCron {
  if (typeof expression !== "string") {
    throw new KvdbConfigError(`Cron expression must be a string, got ${typeof expression}`);
  }
  const trimmed = expression.trim();
  const resolved = PREDEFINED_CRON_ALIASES.get(trimmed.toLowerCase()) ?? trimmed;
  const fields = resolved.split(/\s+/);

  if (fields.length !== 5 || !fields[0] || !fields[1] || !fields[2] || !fields[3] || !fields[4]) {
    throw new KvdbConfigError(
      `Cron expression must have exactly 5 fields (minute hour dayOfMonth month dayOfWeek), got: "${expression}"`,
    );
  }

  // Minute: 0-59
  const minutes = parseField(fields[0], 0, 59);
  // Hour: 0-23
  const hours = parseField(fields[1], 0, 23);
  // Day of Month: 1-31
  const daysOfMonth = parseField(fields[2], 1, 31);
  // Month: 1-12
  const months = parseField(fields[3], 1, 12);
  // Day of Week: 0-7 (0 and 7 are Sunday)
  const rawDaysOfWeek = parseField(fields[4], 0, 7);
  const daysOfWeek = new Set<number>();
  for (const d of rawDaysOfWeek) {
    daysOfWeek.add(d === 7 ? 0 : d);
  }

  return {
    minutes,
    hours,
    daysOfMonth,
    months,
    daysOfWeek,
    domWildcard: fields[2] === "*",
    dowWildcard: fields[4] === "*",
  };
}

const WEEKDAY_MAP = new Map<string, number>([
  ["Sun", 0],
  ["Mon", 1],
  ["Tue", 2],
  ["Wed", 3],
  ["Thu", 4],
  ["Fri", 5],
  ["Sat", 6],
]);

interface ZonedParts {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  dayOfWeek: number;
}

function createTimezoneFormatter(timezone: string): Intl.DateTimeFormat {
  if (typeof timezone !== "string" || timezone.trim().length === 0) {
    throw new KvdbConfigError(`Invalid cron timezone: "${String(timezone)}"`);
  }
  try {
    return new Intl.DateTimeFormat("en-US", {
      timeZone: timezone,
      hourCycle: "h23",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      weekday: "short",
    });
  } catch (cause) {
    throw new KvdbConfigError(`Invalid cron timezone: "${timezone}"`, { cause });
  }
}

function getZonedParts(formatter: Intl.DateTimeFormat, ts: number): ZonedParts {
  const parts = formatter.formatToParts(new Date(ts));
  let year = 0;
  let month = 0;
  let day = 0;
  let hour = 0;
  let minute = 0;
  let dayOfWeek = 0;
  for (const part of parts) {
    switch (part.type) {
      case "year":
        year = Number.parseInt(part.value, 10);
        break;
      case "month":
        month = Number.parseInt(part.value, 10);
        break;
      case "day":
        day = Number.parseInt(part.value, 10);
        break;
      case "hour": {
        const h = Number.parseInt(part.value, 10);
        hour = h === 24 ? 0 : h;
        break;
      }
      case "minute":
        minute = Number.parseInt(part.value, 10);
        break;
      case "weekday":
        dayOfWeek = WEEKDAY_MAP.get(part.value) ?? 0;
        break;
    }
  }
  return { year, month, day, hour, minute, dayOfWeek };
}

function advanceToZonedWallTime(
  formatter: Intl.DateTimeFormat,
  currentTs: number,
  currentOffsetMs: number,
  targetWallUtc: number,
): number {
  let candidate = targetWallUtc - currentOffsetMs;
  const check = getZonedParts(formatter, candidate);
  const checkWallUtc = Date.UTC(check.year, check.month - 1, check.day, check.hour, check.minute);
  const drift = targetWallUtc - checkWallUtc;
  if (drift !== 0) {
    candidate += drift;
  }
  return candidate > currentTs ? candidate : currentTs + 60_000;
}

function getNextCronTimeInTimezone(
  expression: string,
  parsed: ParsedCron,
  fromTimestamp: number,
  timezone: string,
): number {
  const formatter = createTimezoneFormatter(timezone);
  let ts = Math.floor(fromTimestamp / 60_000) * 60_000 + 60_000;

  const maxTimestamp = fromTimestamp + 5 * 366 * 86_400_000;
  const maxIterations = 500_000;
  let iterations = 0;

  while (iterations++ < maxIterations) {
    if (Number.isNaN(ts) || ts > maxTimestamp) {
      break;
    }

    const parts = getZonedParts(formatter, ts);
    const currentWallUtc = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute);
    const currentOffsetMs = currentWallUtc - ts;

    if (!parsed.months.has(parts.month)) {
      const nextYear = parts.month === 12 ? parts.year + 1 : parts.year;
      const nextMonth = parts.month === 12 ? 1 : parts.month + 1;
      const targetWallUtc = Date.UTC(nextYear, nextMonth - 1, 1, 0, 0);
      ts = advanceToZonedWallTime(formatter, ts, currentOffsetMs, targetWallUtc);
      continue;
    }

    const domMatch = parsed.daysOfMonth.has(parts.day);
    const dowMatch = parsed.daysOfWeek.has(parts.dayOfWeek);
    // Standard Vixie cron: if both DOM and DOW are restricted, match either (OR); otherwise match both (AND)
    const dayMatches =
      !parsed.domWildcard && !parsed.dowWildcard ? domMatch || dowMatch : domMatch && dowMatch;

    if (!dayMatches) {
      const targetWallUtc = Date.UTC(parts.year, parts.month - 1, parts.day + 1, 0, 0);
      ts = advanceToZonedWallTime(formatter, ts, currentOffsetMs, targetWallUtc);
      continue;
    }

    if (!parsed.hours.has(parts.hour)) {
      const targetWallUtc = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour + 1, 0);
      ts = advanceToZonedWallTime(formatter, ts, currentOffsetMs, targetWallUtc);
      continue;
    }

    if (!parsed.minutes.has(parts.minute)) {
      ts += 60_000;
      continue;
    }

    return ts;
  }

  throw new KvdbConfigError(`Could not find a matching execution time for cron "${expression}" within 5 years`);
}

/**
 * Compute the next matching timestamp (strictly greater than fromTimestamp)
 * for a given cron expression. Defaults to `"UTC"` for deterministic multi-node
 * scheduling across containers and regions.
 */
export function getNextCronTime(
  expression: string,
  fromTimestamp: number = Date.now(),
  timezone: string = "UTC",
): number {
  if (typeof fromTimestamp !== "number" || !Number.isFinite(fromTimestamp)) {
    throw new KvdbConfigError(`Invalid cron reference timestamp: ${String(fromTimestamp)}`);
  }
  const parsed = parseCronExpression(expression);

  return getNextCronTimeInTimezone(expression, parsed, fromTimestamp, timezone);
}
