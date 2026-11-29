import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { coerceList, resolveKeyOrFn } from "./internal/lists.ts";
import { isEmptyPlainObject, isLuaTruthy } from "./internal/values.ts";
import { getValueAtPath } from "../lib/ObjectPath.ts";

function canonicalJsonKey(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalJsonKey(item)).join(",")}]`;
  }
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([key, val]) => `${JSON.stringify(key)}:${canonicalJsonKey(val)}`);
    return `{${entries.join(",")}}`;
  }
  return JSON.stringify(value);
}

function mapToPlainObject<T>(map: Map<string, T>): Record<string, T> {
  const out: Record<string, T> = {};
  for (const [key, value] of map.entries()) {
    Object.defineProperty(out, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return out;
}

@LuaBinder({ namespace: "List", readonly: true })
export class ListBindings extends LuaBindings {
  @LuaBinding()
  static map(list: unknown, fn: unknown) {
    if (typeof fn !== "function") {
      throw new Error("List.map requires a callback");
    }
    return coerceList(list, "List.map").map((item, index, values) =>
      fn(item, index + 1, values)
    );
  }

  @LuaBinding()
  static filter(list: unknown, fn: unknown) {
    if (typeof fn !== "function") {
      throw new Error("List.filter requires a callback");
    }
    return coerceList(list, "List.filter").filter((item, index, values) =>
      isLuaTruthy(fn(item, index + 1, values))
    );
  }

  @LuaBinding()
  static reduce(list: unknown, initial: unknown, fn: unknown) {
    if (typeof fn !== "function") {
      throw new Error("List.reduce requires a callback");
    }
    return coerceList(list, "List.reduce").reduce(
      (acc, item, index, values) => fn(acc, item, index + 1, values),
      initial,
    );
  }

  @LuaBinding()
  static find(list: unknown, fn: unknown) {
    if (typeof fn !== "function") {
      throw new Error("List.find requires a callback");
    }
    return coerceList(list, "List.find").find((item, index, values) =>
      isLuaTruthy(fn(item, index + 1, values))
    );
  }

  @LuaBinding()
  static flatMap(list: unknown, fn: unknown) {
    if (typeof fn !== "function") {
      throw new Error("List.flatMap requires a callback");
    }
    const values = coerceList(list, "List.flatMap");
    const out: unknown[] = [];
    for (const [index, item] of values.entries()) {
      const mapped = fn(item, index + 1, values);
      if (Array.isArray(mapped)) {
        out.push(...mapped);
      } else if (isEmptyPlainObject(mapped)) {
        // An empty Lua table `{}` represents an empty list.
        continue;
      } else if (mapped !== null && mapped !== undefined) {
        out.push(mapped);
      }
    }
    return out;
  }

  @LuaBinding()
  static groupBy(list: unknown, keyOrFn: unknown) {
    const values = coerceList(list, "List.groupBy");
    const groups = new Map<string, unknown[]>();
    values.forEach((item, index) => {
      const key = String(
        resolveKeyOrFn(item, keyOrFn, "List.groupBy", index, values),
      );
      const bucket = groups.get(key);
      if (bucket) {
        bucket.push(item);
      } else {
        groups.set(key, [item]);
      }
    });
    return mapToPlainObject(groups);
  }

  @LuaBinding()
  static indexBy(list: unknown, keyOrFn: unknown) {
    const values = coerceList(list, "List.indexBy");
    const indexed = new Map<string, unknown>();
    values.forEach((item, index) => {
      const key = String(
        resolveKeyOrFn(item, keyOrFn, "List.indexBy", index, values),
      );
      indexed.set(key, item);
    });
    return mapToPlainObject(indexed);
  }

  @LuaBinding()
  static pluck(list: unknown, path: unknown) {
    if (typeof path !== "string" || !path.trim()) {
      throw new Error("List.pluck requires a non-empty path string");
    }
    return coerceList(list, "List.pluck").map((item) => {
      try {
        return getValueAtPath(item, path);
      } catch {
        return null;
      }
    });
  }

  @LuaBinding()
  static unique(list: unknown) {
    const out: unknown[] = [];
    const seen = new Set<string>();
    for (const item of coerceList(list, "List.unique")) {
      const key = canonicalJsonKey(item);
      if (seen.has(key)) continue;
      seen.add(key);
      out.push(item);
    }
    return out;
  }

  @LuaBinding()
  static compact(list: unknown) {
    return coerceList(list, "List.compact").filter((item) =>
      item !== null && item !== undefined
    );
  }

  @LuaBinding()
  static countBy(list: unknown, keyOrFn: unknown) {
    const values = coerceList(list, "List.countBy");
    const counts = new Map<string, number>();
    values.forEach((item, index) => {
      const key = String(
        resolveKeyOrFn(item, keyOrFn, "List.countBy", index, values),
      );
      counts.set(key, (counts.get(key) ?? 0) + 1);
    });
    return mapToPlainObject(counts);
  }
}
