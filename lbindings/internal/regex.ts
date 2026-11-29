import { toErrorMessage } from "./values.ts";

export function compileLuaRegex(
  pattern: unknown,
  flags: unknown,
  helperName: string,
  options: { global?: boolean } = {},
): RegExp {
  if (typeof pattern !== "string") {
    throw new Error(`${helperName} requires a regex pattern string`);
  }
  const rawFlags = flags === undefined || flags === null ? "" : String(flags);
  const allowedFlags = new Set(["d", "g", "i", "m", "s", "u", "v", "y"]);
  const seenFlags = new Set<string>();
  let normalizedFlags = "";
  for (const flag of rawFlags) {
    if (!allowedFlags.has(flag)) {
      throw new Error(`${helperName} received invalid regex flag '${flag}'`);
    }
    if (seenFlags.has(flag)) continue;
    seenFlags.add(flag);
    normalizedFlags += flag;
  }
  if (options.global && !seenFlags.has("g")) {
    normalizedFlags += "g";
  }

  try {
    return new RegExp(pattern, normalizedFlags);
  } catch (error) {
    throw new Error(
      `${helperName} received invalid regex: ${toErrorMessage(error)}`,
    );
  }
}

const utf8Encoder = new TextEncoder();

export function regexMatchToObject(
  match: RegExpExecArray,
): Record<string, unknown> {
  const utf16Index = match.index ?? 0;
  const byteOffset = typeof match.input === "string"
    ? utf8Encoder.encode(match.input.slice(0, utf16Index)).length
    : utf16Index;
  return {
    value: match[0],
    index: byteOffset + 1,
    captures: match.slice(1).map((value) => value ?? null),
    groups: match.groups ? { ...match.groups } : {},
  };
}
