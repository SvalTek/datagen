import { getValueAtPath } from "../../lib/ObjectPath.ts";

export function coerceList(value: unknown, helperName: string): unknown[] {
  if (Array.isArray(value)) return value;
  if (!value || typeof value !== "object") {
    throw new Error(`${helperName} requires an array-like table`);
  }

  const record = value as Record<string, unknown>;
  const numericKeys = Object.keys(record)
    .filter((key) => /^\d+$/.test(key))
    .map((key) => Number.parseInt(key, 10))
    .sort((a, b) => a - b);

  if (numericKeys.length === 0) {
    throw new Error(`${helperName} requires an array-like table`);
  }

  const out: unknown[] = [];
  for (let index = 0; index < numericKeys.length; index++) {
    const expected = index + 1;
    if (numericKeys[index] !== expected) {
      throw new Error(`${helperName} requires contiguous 1-based indices`);
    }
    out.push(record[String(expected)]);
  }
  return out;
}

export function coerceStringList(value: unknown, helperName: string): string[] {
  return coerceList(value, helperName).map((item) => String(item));
}

export function resolveKeyOrFn(
  item: unknown,
  keyOrFn: unknown,
  helperName: string,
  index: number,
  list: unknown[],
): unknown {
  if (typeof keyOrFn === "string") {
    return getValueAtPath(item, keyOrFn);
  }
  if (typeof keyOrFn === "function") {
    return keyOrFn(item, index + 1, list);
  }
  throw new Error(`${helperName} requires a path string or callback`);
}
