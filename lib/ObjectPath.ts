export function splitPath(path: string): string[] {
  return path.split(".").map((segment) => segment.trim()).filter(Boolean);
}

export function getValueAtPath(root: unknown, path: string): unknown {
  const parts = splitPath(path);
  let current: unknown = root;

  for (const part of parts) {
    if (!current || typeof current !== "object" || Array.isArray(current)) {
      throw new Error(`Path '${path}' is not traversable at '${part}'`);
    }

    if (!(part in current)) {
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
    if (!(part in current)) {
      throw new Error(`Path '${path}' does not exist`);
    }
    current = (current as Record<string, unknown>)[part];
  }

  const lastPart = parts[parts.length - 1];
  if (!current || typeof current !== "object" || Array.isArray(current)) {
    throw new Error(`Path '${path}' is not traversable at '${lastPart}'`);
  }
  if (!(lastPart in current)) {
    throw new Error(`Path '${path}' does not exist`);
  }

  (current as Record<string, unknown>)[lastPart] = value;
  return clone;
}

export function setValueAtPathCloneOrCreate<T>(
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

    const currentObject = current as Record<string, unknown>;
    const next = currentObject[part];
    if (next === undefined) {
      currentObject[part] = {};
      current = currentObject[part];
      continue;
    }

    if (!next || typeof next !== "object" || Array.isArray(next)) {
      throw new Error(`Path '${path}' is not traversable at '${part}'`);
    }

    current = next;
  }

  const lastPart = parts[parts.length - 1];
  if (!current || typeof current !== "object" || Array.isArray(current)) {
    throw new Error(`Path '${path}' is not traversable at '${lastPart}'`);
  }

  (current as Record<string, unknown>)[lastPart] = value;
  return clone;
}

export function setValueAtPathCreate(
  root: unknown,
  path: string,
  value: unknown,
): unknown {
  const clone = structuredClone(root ?? {});
  const parts = splitPath(path);
  if (parts.length === 0) {
    return structuredClone(value);
  }

  if (!clone || typeof clone !== "object" || Array.isArray(clone)) {
    throw new Error(`Path '${path}' requires an object root`);
  }

  let current: Record<string, unknown> = clone as Record<string, unknown>;
  for (let index = 0; index < parts.length - 1; index++) {
    const part = parts[index];
    const next = current[part];
    if (next === undefined) {
      current[part] = {};
    } else if (!next || typeof next !== "object" || Array.isArray(next)) {
      throw new Error(`Path '${path}' is not traversable at '${part}'`);
    }
    current = current[part] as Record<string, unknown>;
  }

  current[parts[parts.length - 1]] = structuredClone(value);
  return clone;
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
    const next = current[part];
    if (!next || typeof next !== "object" || Array.isArray(next)) {
      return clone;
    }
    current = next as Record<string, unknown>;
  }

  delete current[parts[parts.length - 1]];
  return clone;
}
