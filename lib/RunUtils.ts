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
