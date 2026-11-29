const FORBIDDEN_PATH_SEGMENTS = new Set([
  "__proto__",
  "constructor",
  "prototype",
]);

export function splitPath(path: string): string[] {
  const parts = path.split(".").map((segment) => segment.trim()).filter(
    Boolean,
  );
  for (const part of parts) {
    if (FORBIDDEN_PATH_SEGMENTS.has(part)) {
      throw new Error(`Forbidden path segment '${part}' in path '${path}'`);
    }
  }
  return parts;
}

export function getValueAtPath(root: unknown, path: string): unknown {
  const parts = splitPath(path);
  let current: unknown = root;

  for (const part of parts) {
    if (!current || typeof current !== "object" || Array.isArray(current)) {
      throw new Error(`Path '${path}' is not traversable at '${part}'`);
    }

    if (!Object.hasOwn(current, part)) {
      throw new Error(`Path '${path}' does not exist`);
    }

    current = (current as Record<string, unknown>)[part];
  }

  return current;
}

export function setValueAtPathClone<T>(
  root: T,
  path: string,
  value: unknown,
): T {
  const clone = structuredClone(root);
  const parts = splitPath(path);

  if (parts.length === 0) {
    return value as T;
  }

  let current: unknown = clone;
  for (let index = 0; index < parts.length - 1; index++) {
    const part = parts[index];
    if (!current || typeof current !== "object" || Array.isArray(current)) {
      throw new Error(`Path '${path}' is not traversable at '${part}'`);
    }
    if (!Object.hasOwn(current, part)) {
      throw new Error(`Path '${path}' does not exist`);
    }
    current = (current as Record<string, unknown>)[part];
  }

  const lastPart = parts[parts.length - 1];
  if (!current || typeof current !== "object" || Array.isArray(current)) {
    throw new Error(`Path '${path}' is not traversable at '${lastPart}'`);
  }
  if (!Object.hasOwn(current, lastPart)) {
    throw new Error(`Path '${path}' does not exist`);
  }

  (current as Record<string, unknown>)[lastPart] = value;
  return clone;
}

function setAtPathOrCreateInternal(
  root: unknown,
  path: string,
  value: unknown,
  options: { defaultRoot: boolean; cloneValue: boolean },
): unknown {
  const clone = structuredClone(
    options.defaultRoot ? (root ?? {}) : root,
  );
  const parts = splitPath(path);
  const assignedValue = options.cloneValue ? structuredClone(value) : value;

  if (parts.length === 0) {
    return assignedValue;
  }

  if (!clone || typeof clone !== "object" || Array.isArray(clone)) {
    throw new Error(
      options.defaultRoot
        ? `Path '${path}' requires an object root`
        : `Path '${path}' is not traversable at '${parts[0]}'`,
    );
  }

  let current = clone as Record<string, unknown>;
  for (let index = 0; index < parts.length - 1; index++) {
    const part = parts[index];
    const next = Object.hasOwn(current, part) ? current[part] : undefined;
    if (next === undefined) {
      current[part] = {};
    } else if (!next || typeof next !== "object" || Array.isArray(next)) {
      throw new Error(`Path '${path}' is not traversable at '${part}'`);
    }
    current = current[part] as Record<string, unknown>;
  }

  current[parts[parts.length - 1]] = assignedValue;
  return clone;
}

export function setValueAtPathCloneOrCreate<T>(
  root: T,
  path: string,
  value: unknown,
): T {
  return setAtPathOrCreateInternal(root, path, value, {
    defaultRoot: false,
    cloneValue: false,
  }) as T;
}

export function setValueAtPathCreate(
  root: unknown,
  path: string,
  value: unknown,
): unknown {
  return setAtPathOrCreateInternal(root, path, value, {
    defaultRoot: true,
    cloneValue: true,
  });
}

export function deleteValueAtPath(root: unknown, path: string): unknown {
  const clone = structuredClone(root ?? {});
  const parts = splitPath(path);
  if (parts.length === 0) return clone;
  if (!clone || typeof clone !== "object" || Array.isArray(clone)) {
    throw new Error(`Path '${path}' requires an object root`);
  }

  let current: Record<string, unknown> = clone as Record<string, unknown>;
  for (let index = 0; index < parts.length - 1; index++) {
    const part = parts[index];
    const next = Object.hasOwn(current, part) ? current[part] : undefined;
    if (!next || typeof next !== "object" || Array.isArray(next)) {
      return clone;
    }
    current = next as Record<string, unknown>;
  }

  delete current[parts[parts.length - 1]];
  return clone;
}
