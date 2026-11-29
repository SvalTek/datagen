import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { compileLuaRegex, regexMatchToObject } from "./internal/regex.ts";

@LuaBinder({ namespace: "Regex", readonly: true })
export class RegexBindings extends LuaBindings {
  @LuaBinding()
  static test(value: unknown, pattern: unknown, flags?: unknown) {
    const regex = compileLuaRegex(pattern, flags, "Regex.test");
    return regex.test(String(value ?? ""));
  }

  @LuaBinding()
  static match(value: unknown, pattern: unknown, flags?: unknown) {
    const regex = compileLuaRegex(pattern, flags, "Regex.match");
    const match = regex.exec(String(value ?? ""));
    return match ? regexMatchToObject(match) : undefined;
  }

  @LuaBinding()
  static matches(value: unknown, pattern: unknown, flags?: unknown) {
    const regex = compileLuaRegex(pattern, flags, "Regex.matches", {
      global: true,
    });
    return [...String(value ?? "").matchAll(regex)].map(regexMatchToObject);
  }

  @LuaBinding()
  static replace(
    value: unknown,
    pattern: unknown,
    replacement: unknown,
    flags?: unknown,
  ) {
    const regex = compileLuaRegex(pattern, flags, "Regex.replace", {
      global: true,
    });
    return String(value ?? "").replace(regex, String(replacement ?? ""));
  }

  @LuaBinding()
  static split(value: unknown, pattern: unknown, flags?: unknown) {
    const regex = compileLuaRegex(pattern, flags, "Regex.split");
    return String(value ?? "").split(regex);
  }
}
