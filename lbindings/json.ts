import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { coerceList } from "./internal/lists.ts";

@LuaBinder({ namespace: "Json", readonly: true })
export class JsonBindings extends LuaBindings {
  @LuaBinding()
  static encode(value: unknown) {
    return JSON.stringify(value);
  }

  @LuaBinding()
  static pretty(value: unknown) {
    return JSON.stringify(value, null, 2);
  }

  @LuaBinding()
  static encodeLines(list: unknown) {
    return coerceList(list, "Json.encodeLines").map((item) =>
      JSON.stringify(item)
    )
      .join("\n");
  }

  @LuaBinding()
  static decode(text: unknown, defaultValue?: unknown) {
    if (typeof text !== "string") return defaultValue;
    try {
      return JSON.parse(text);
    } catch {
      return defaultValue;
    }
  }

  @LuaBinding()
  static decodeLines(text: unknown) {
    if (typeof text !== "string") {
      throw new Error("Json.decodeLines requires a string");
    }
    return text.split(/\r?\n/).map((line) => line.trim()).filter(Boolean).map(
      (line) => JSON.parse(line),
    );
  }
}
