import { dirname } from "@std/path";

export function toErrorDetail(error: unknown): Record<string, unknown> {
  if (error instanceof Error) {
    return {
      name: error.name,
      message: error.message,
      ...(error.cause !== undefined
        ? {
          cause: error.cause instanceof Error
            ? { name: error.cause.name, message: error.cause.message }
            : String(error.cause),
        }
        : {}),
    };
  }
  return { message: String(error) };
}

export function stringifyJson(value: unknown): string {
  return JSON.stringify(
    value,
    (_key, currentValue) => {
      if (currentValue instanceof Error) {
        return toErrorDetail(currentValue);
      }
      return currentValue;
    },
    2,
  );
}

export async function ensureParentDir(filePath: string): Promise<void> {
  const parent = dirname(filePath);
  if (!parent || parent === ".") return;
  try {
    await Deno.mkdir(parent, { recursive: true });
  } catch (error) {
    if (error instanceof Deno.errors.AlreadyExists) {
      return;
    }
    throw error;
  }
}

export function isAbortError(
  error: unknown,
  visited = new Set<unknown>(),
): boolean {
  if (!error || typeof error !== "object") return false;
  if (visited.has(error)) return false;
  visited.add(error);

  if (error instanceof DOMException && error.name === "AbortError") {
    return true;
  }
  if (error instanceof Error && error.name === "AbortError") {
    return true;
  }
  if ("cause" in error) {
    return isAbortError((error as { cause?: unknown }).cause, visited);
  }
  return false;
}

export function toAbortError(signal: AbortSignal): Error {
  const reason = signal.reason;
  if (reason instanceof Error) {
    return reason;
  }
  const message = typeof reason === "string" && reason.trim()
    ? reason
    : "Operation aborted";
  return new DOMException(message, "AbortError");
}

export function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw toAbortError(signal);
  }
}

export function resolveTaskName(
  pipelineName: string | undefined,
  pipelinePath: string,
  options: { fallbackOnInvalidName?: boolean } = {},
): string {
  if (pipelineName?.trim()) {
    const trimmed = pipelineName.trim();
    if (/[\\/]/.test(trimmed)) {
      if (options.fallbackOnInvalidName) {
        return "task";
      }
      throw new Error(
        "Pipeline name must not contain path separators because it is used for artifact filenames",
      );
    }
    return trimmed;
  }
  const pathParts = pipelinePath.split(/[/\\]/);
  const fileName = pathParts[pathParts.length - 1] || "task";
  return fileName.replace(/\.[^.]+$/, "") || "task";
}
