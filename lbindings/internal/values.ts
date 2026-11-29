export function toErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

export function isEmptyPlainObject(value: unknown): boolean {
  return isRecord(value) && Object.keys(value).length === 0;
}

export function isLuaTruthy(value: unknown): boolean {
  return value !== false && value !== null && value !== undefined;
}

export function validateSerializable(
  value: unknown,
  path = "$",
  ancestors = new WeakSet<object>(),
  validated = new WeakSet<object>(),
): string | null {
  if (value === undefined) return `${path} is undefined`;
  if (typeof value === "function") return `${path} is a function`;
  if (typeof value === "symbol") return `${path} is a symbol`;
  if (typeof value === "bigint") return `${path} is a bigint`;
  if (typeof value === "number" && !Number.isFinite(value)) {
    return `${path} is not a finite number`;
  }
  if (value === null) return null;
  if (typeof value === "object") {
    const obj = value as object;
    if (ancestors.has(obj)) return `${path} contains a circular reference`;
    if (validated.has(obj)) return null;
    ancestors.add(obj);
    try {
      if (Array.isArray(obj)) {
        for (let index = 0; index < obj.length; index++) {
          const issue = validateSerializable(
            obj[index],
            `${path}[${index}]`,
            ancestors,
            validated,
          );
          if (issue) return issue;
        }
      } else {
        for (
          const [key, nested] of Object.entries(obj as Record<string, unknown>)
        ) {
          const issue = validateSerializable(
            nested,
            `${path}.${key}`,
            ancestors,
            validated,
          );
          if (issue) return issue;
        }
      }
    } finally {
      ancestors.delete(obj);
    }
    validated.add(obj);
    return null;
  }
  return null;
}

export function assertSerializable(value: unknown, label: string): void {
  const issue = validateSerializable(value, label);
  if (issue) {
    throw new Error(`${label} must be JSON-serializable: ${issue}`);
  }
  JSON.stringify(value);
}

export function valueType(value: unknown): string {
  if (value === null || value === undefined) return "nil";
  if (Array.isArray(value)) return "array";
  if (typeof value === "object") return "table";
  if (typeof value === "string") return "string";
  if (typeof value === "number") return "number";
  if (typeof value === "boolean") return "boolean";
  return typeof value;
}

export function requireType(
  value: unknown,
  expectedType: string,
  message?: string,
): unknown {
  // An empty Lua table `{}` marshals as `{}` in JS.
  if (expectedType === "array" && isEmptyPlainObject(value)) {
    return [];
  }
  if (valueType(value) !== expectedType) {
    throw new Error(
      message ?? `Expected ${expectedType}, got ${valueType(value)}`,
    );
  }
  return value;
}
