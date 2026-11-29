import { isRecord } from "./values.ts";
import { coerceStringList } from "./lists.ts";
import {
  deleteValueAtPath,
  getValueAtPath,
  setValueAtPathCreate,
} from "../../lib/ObjectPath.ts";

const FORBIDDEN_MERGE_KEYS = new Set(["__proto__", "constructor", "prototype"]);

export function deepMerge(a: unknown, b: unknown): unknown {
  if (!isRecord(a) || !isRecord(b)) {
    return structuredClone(b);
  }

  const out = structuredClone(a);
  for (const [key, value] of Object.entries(b)) {
    if (FORBIDDEN_MERGE_KEYS.has(key)) {
      throw new Error(`Forbidden object key '${key}' in Object.merge`);
    }
    const existing = Object.hasOwn(out, key) ? out[key] : undefined;
    out[key] = isRecord(existing) && isRecord(value)
      ? deepMerge(existing, value)
      : structuredClone(value);
  }
  return out;
}

export function pickPaths(
  root: unknown,
  paths: unknown,
): Record<string, unknown> {
  let out: Record<string, unknown> = {};
  for (const path of coerceStringList(paths, "Object.pick")) {
    try {
      const value = getValueAtPath(root, path);
      out = setValueAtPathCreate(out, path, value) as Record<string, unknown>;
    } catch {
      // ignore missing paths
    }
  }
  return out;
}

export function omitPaths(root: unknown, paths: unknown): unknown {
  let out = structuredClone(root);
  for (const path of coerceStringList(paths, "Object.omit")) {
    out = deleteValueAtPath(out, path);
  }
  return out;
}
