export function toSlug(value: string): string {
  return value
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

export function normalizeWhitespace(value: unknown): string {
  return String(value ?? "").replace(/\s+/g, " ").trim();
}

export function truncateText(
  value: unknown,
  maxLen: number,
  suffix = "...",
): string {
  const text = String(value ?? "");
  if (!Number.isFinite(maxLen) || maxLen < 0) {
    throw new Error("Text.truncate requires maxLen >= 0");
  }
  if (text.length <= maxLen) return text;
  if (maxLen <= suffix.length) return suffix.slice(0, maxLen);
  return `${text.slice(0, maxLen - suffix.length)}${suffix}`;
}
