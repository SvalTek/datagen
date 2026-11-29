import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { coerceList } from "./internal/lists.ts";
import { normalizeWhitespace, toSlug, truncateText } from "./internal/text.ts";

@LuaBinder({ namespace: "Text", readonly: true })
export class TextBindings extends LuaBindings {
  @LuaBinding()
  static trim(value: unknown) {
    return String(value ?? "").trim();
  }

  @LuaBinding()
  static lower(value: unknown) {
    return String(value ?? "").toLowerCase();
  }

  @LuaBinding()
  static upper(value: unknown) {
    return String(value ?? "").toUpperCase();
  }

  @LuaBinding()
  static slug(value: unknown) {
    return toSlug(String(value ?? ""));
  }

  @LuaBinding()
  static isBlank(value: unknown) {
    return String(value ?? "").trim().length === 0;
  }

  @LuaBinding()
  static normalizeWhitespace(value: unknown) {
    return normalizeWhitespace(value);
  }

  @LuaBinding()
  static split(value: unknown, separator?: unknown) {
    return String(value ?? "").split(
      separator == null ? /\s+/ : String(separator),
    );
  }

  @LuaBinding()
  static join(list: unknown, separator?: unknown) {
    return coerceList(list, "Text.join").map((item) => String(item)).join(
      separator == null ? "" : String(separator),
    );
  }

  @LuaBinding()
  static startsWith(value: unknown, prefix: unknown) {
    return String(value ?? "").startsWith(String(prefix ?? ""));
  }

  @LuaBinding()
  static endsWith(value: unknown, suffix: unknown) {
    return String(value ?? "").endsWith(String(suffix ?? ""));
  }

  @LuaBinding()
  static contains(value: unknown, needle: unknown) {
    return String(value ?? "").includes(String(needle ?? ""));
  }

  @LuaBinding()
  static truncate(value: unknown, maxLen: unknown, suffix?: unknown) {
    if (typeof maxLen !== "number") {
      throw new Error("Text.truncate requires numeric maxLen >= 0");
    }
    return truncateText(
      value,
      maxLen,
      suffix == null ? "..." : String(suffix),
    );
  }
}
