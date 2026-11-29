import { parse } from "@std/yaml";
import {
  type PipelineDocumentInput,
  PipelineDocumentSchema,
} from "../structures/TaskSchema.ts";

export class PipelineParseError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "PipelineParseError";
  }
}

export class PipelineValidationError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "PipelineValidationError";
  }
}

export function parsePipelineYaml(yamlText: string): PipelineDocumentInput {
  let parsed: unknown;

  try {
    parsed = parse(yamlText);
  } catch (error) {
    const detail = error instanceof Error ? `: ${error.message}` : "";
    throw new PipelineParseError(`Failed to parse pipeline YAML${detail}`, {
      cause: error,
    });
  }

  const validated = PipelineDocumentSchema.safeParse(parsed);
  if (!validated.success) {
    const details = validated.error.issues.map((issue) => {
      const path = issue.path.length > 0 ? `${issue.path.join(".")}: ` : "";
      return `${path}${issue.message}`;
    }).join("; ");
    throw new PipelineValidationError(
      `Pipeline YAML failed schema validation: ${details}`,
      {
        cause: validated.error,
      },
    );
  }

  return validated.data;
}

export async function loadPipelineFromFile(
  filePath: string,
): Promise<PipelineDocumentInput> {
  const yamlText = await Deno.readTextFile(filePath);
  return parsePipelineYaml(yamlText);
}
