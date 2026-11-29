import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { coerceList, resolveKeyOrFn } from "./internal/lists.ts";
import { getValueAtPath } from "../lib/ObjectPath.ts";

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
      Boolean(fn(item, index + 1, values))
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
      Boolean(fn(item, index + 1, values))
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
      } else if (mapped !== null && mapped !== undefined) {
        out.push(mapped);
      }
    }
    return out;
  }

  @LuaBinding()
  static groupBy(list: unknown, keyOrFn: unknown) {
    const values = coerceList(list, "List.groupBy");
    const out: Record<string, unknown[]> = {};
    values.forEach((item, index) => {
      const key = String(
        resolveKeyOrFn(item, keyOrFn, "List.groupBy", index, values),
      );
      out[key] ??= [];
      out[key].push(item);
    });
    return out;
  }

  @LuaBinding()
  static indexBy(list: unknown, keyOrFn: unknown) {
    const values = coerceList(list, "List.indexBy");
    const out: Record<string, unknown> = {};
    values.forEach((item, index) => {
      const key = String(
        resolveKeyOrFn(item, keyOrFn, "List.indexBy", index, values),
      );
      out[key] = item;
    });
    return out;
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
      const key = JSON.stringify(item);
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
    const out: Record<string, number> = {};
    values.forEach((item, index) => {
      const key = String(
        resolveKeyOrFn(item, keyOrFn, "List.countBy", index, values),
      );
      out[key] = (out[key] ?? 0) + 1;
    });
    return out;
  }
}
