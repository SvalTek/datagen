import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { isLuaTruthy, requireType, toErrorMessage } from "./internal/values.ts";
import { getValueAtPath } from "../lib/ObjectPath.ts";

@LuaBinder({ namespace: "Check", readonly: true })
export class CheckBindings extends LuaBindings {
  @LuaBinding()
  static assert(condition: unknown, message: unknown) {
    if (!isLuaTruthy(condition)) {
      throw new Error(
        typeof message === "string" && message.trim()
          ? message
          : "Check.assert failed",
      );
    }
    return true;
  }

  @LuaBinding()
  static fail(message: unknown) {
    throw new Error(
      typeof message === "string" && message.trim()
        ? message
        : "Check.fail invoked",
    );
  }

  @LuaBinding()
  static require(value: unknown, message?: unknown) {
    if (value === null || value === undefined) {
      throw new Error(
        typeof message === "string" && message.trim()
          ? message
          : "Required value is missing",
      );
    }
    return value;
  }

  @LuaBinding()
  static requirePath(root: unknown, path: unknown, message?: unknown) {
    if (typeof path !== "string" || !path.trim()) {
      throw new Error("Check.requirePath requires a non-empty path string");
    }
    try {
      return getValueAtPath(root, path);
    } catch (error) {
      throw new Error(
        typeof message === "string" && message.trim()
          ? message
          : `Required path is missing: ${path} (${toErrorMessage(error)})`,
      );
    }
  }

  @LuaBinding()
  static requireType(value: unknown, expectedType: unknown, message?: unknown) {
    if (typeof expectedType !== "string" || !expectedType.trim()) {
      throw new Error(
        "Check.requireType requires an expected type string",
      );
    }
    return requireType(
      value,
      expectedType.trim(),
      typeof message === "string" ? message : undefined,
    );
  }
}
