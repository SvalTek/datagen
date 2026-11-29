import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { toErrorMessage } from "./internal/values.ts";
import { deepMerge, omitPaths, pickPaths } from "./internal/objects.ts";
import {
  deleteValueAtPath,
  getValueAtPath,
  setValueAtPathClone,
  setValueAtPathCreate,
} from "../lib/ObjectPath.ts";

@LuaBinder({ namespace: "Object", readonly: true })
export class ObjectBindings extends LuaBindings {
  @LuaBinding()
  static get(root: unknown, path: unknown, defaultValue?: unknown) {
    if (typeof path !== "string" || !path.trim()) return defaultValue;
    try {
      return getValueAtPath(root, path);
    } catch {
      return defaultValue;
    }
  }

  @LuaBinding()
  static getOrThrow(root: unknown, path: unknown, message?: unknown) {
    if (typeof path !== "string" || !path.trim()) {
      throw new Error("Object.getOrThrow requires a non-empty path string");
    }
    try {
      return getValueAtPath(root, path);
    } catch (error) {
      throw new Error(
        typeof message === "string" && message.trim()
          ? message
          : `Path '${path}' is missing: ${toErrorMessage(error)}`,
      );
    }
  }

  @LuaBinding()
  static has(root: unknown, path: unknown) {
    if (typeof path !== "string" || !path.trim()) return false;
    try {
      getValueAtPath(root, path);
      return true;
    } catch {
      return false;
    }
  }

  @LuaBinding()
  static set(root: unknown, path: unknown, value: unknown) {
    if (typeof path !== "string" || !path.trim()) {
      throw new Error("Object.set requires a non-empty path string");
    }
    return setValueAtPathClone(root, path, value);
  }

  @LuaBinding()
  static setOrCreate(root: unknown, path: unknown, value: unknown) {
    if (typeof path !== "string" || !path.trim()) {
      throw new Error(
        "Object.setOrCreate requires a non-empty path string",
      );
    }
    return setValueAtPathCreate(root, path, value);
  }

  @LuaBinding()
  static delete(root: unknown, path: unknown) {
    if (typeof path !== "string" || !path.trim()) {
      throw new Error("Object.delete requires a non-empty path string");
    }
    return deleteValueAtPath(root, path);
  }

  @LuaBinding()
  static merge(a: unknown, b: unknown) {
    return deepMerge(a, b);
  }

  @LuaBinding()
  static pick(root: unknown, paths: unknown) {
    return pickPaths(root, paths);
  }

  @LuaBinding()
  static omit(root: unknown, paths: unknown) {
    return omitPaths(root, paths);
  }

  @LuaBinding()
  static clone(value: unknown) {
    return structuredClone(value);
  }
}
