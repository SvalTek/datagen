import type { PipelineInputConfig } from "../structures/TaskSchema.ts";
import {
  InputDatasetRemapError,
  remapInputDataset,
  remapInputRecord,
} from "./InputDatasetRemapper.ts";

export class InputDatasetParseError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "InputDatasetParseError";
  }
}

export class InputDatasetValidationError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "InputDatasetValidationError";
  }
}

export { InputDatasetRemapError } from "./InputDatasetRemapper.ts";

export function inferInputFormat(
  filePath: string,
): "json" | "jsonl" {
  const normalized = filePath.toLowerCase();
  if (normalized.endsWith(".jsonl")) return "jsonl";
  if (normalized.endsWith(".json")) return "json";
  throw new InputDatasetValidationError(
    `Could not infer input format from path: ${filePath}`,
  );
}

function stripBom(text: string): string {
  return text.startsWith("\uFEFF") ? text.slice(1) : text;
}

async function* readNonEmptyLines(
  path: string,
): AsyncGenerator<{ line: string; lineNo: number }> {
  const file = await Deno.open(path, { read: true });
  const decoder = new TextDecoder();
  const buffer = new Uint8Array(64 * 1024);
  let carry = "";
  let lineNo = 0;

  try {
    while (true) {
      const readCount = await file.read(buffer);
      if (readCount === null) {
        break;
      }
      carry += decoder.decode(buffer.subarray(0, readCount), { stream: true });
      let newlineIndex = carry.indexOf("\n");
      while (newlineIndex >= 0) {
        let rawLine = carry.slice(0, newlineIndex).replace(/\r$/, "");
        carry = carry.slice(newlineIndex + 1);
        lineNo++;
        if (lineNo === 1) rawLine = stripBom(rawLine);
        const line = rawLine.trim();
        if (line.length > 0) {
          yield { line, lineNo };
        }
        newlineIndex = carry.indexOf("\n");
      }
    }

    carry += decoder.decode();
    let tailRaw = carry.replace(/\r$/, "");
    if (lineNo === 0) tailRaw = stripBom(tailRaw);
    const tail = tailRaw.trim();
    if (tail.length > 0) {
      lineNo++;
      yield { line: tail, lineNo };
    }
  } finally {
    file.close();
  }
}

function parseJsonArray(text: string, filePath: string): unknown[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(stripBom(text));
  } catch (error) {
    throw new InputDatasetParseError(
      `Failed to parse JSON input file: ${filePath}`,
      { cause: error },
    );
  }

  if (!Array.isArray(parsed)) {
    throw new InputDatasetValidationError(
      `JSON input file must contain a top-level array: ${filePath}`,
    );
  }

  return parsed;
}

function applyRecordSlice(
  records: unknown[],
  input: PipelineInputConfig,
): unknown[] {
  const offset = input.offset ?? 0;
  const limit = input.limit;

  if (limit === undefined) {
    return records.slice(offset);
  }
  if (limit <= 0) {
    return [];
  }

  return records.slice(offset, offset + limit);
}

function parseJsonl(
  text: string,
  filePath: string,
  input: PipelineInputConfig,
): unknown[] {
  const offset = input.offset ?? 0;
  const limit = input.limit;
  if (limit !== undefined && limit <= 0) {
    return [];
  }

  const records: unknown[] = [];
  const lines = stripBom(text).split(/\r?\n/);
  let seenRecords = 0;

  for (let index = 0; index < lines.length; index++) {
    const line = lines[index].trim();
    if (!line) continue;

    if (seenRecords < offset) {
      seenRecords++;
      continue;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch (error) {
      throw new InputDatasetParseError(
        `Failed to parse JSONL input file ${filePath} at line ${index + 1}`,
        { cause: error },
      );
    }

    records.push(parsed);
    seenRecords++;
    if (limit !== undefined && records.length >= limit) {
      break;
    }
  }

  return records;
}

async function parseJsonlStreamed(
  filePath: string,
  input: PipelineInputConfig,
): Promise<unknown[]> {
  const offset = input.offset ?? 0;
  const limit = input.limit;
  if (limit !== undefined && limit <= 0) {
    return [];
  }

  const records: unknown[] = [];
  let seenRecords = 0;

  for await (const { line, lineNo } of readNonEmptyLines(filePath)) {
    if (seenRecords < offset) {
      seenRecords++;
      continue;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch (error) {
      throw new InputDatasetParseError(
        `Failed to parse JSONL input file ${filePath} at line ${lineNo}`,
        { cause: error },
      );
    }

    records.push(parsed);
    seenRecords++;
    if (limit !== undefined && records.length >= limit) {
      break;
    }
  }

  return records;
}

export async function* streamInputDataset(
  input: PipelineInputConfig,
): AsyncGenerator<unknown> {
  const format = input.format ?? inferInputFormat(input.path);
  if (format !== "jsonl") {
    throw new InputDatasetValidationError(
      `readMode=stream is currently only supported for jsonl input: ${input.path}`,
    );
  }

  const offset = input.offset ?? 0;
  const limit = input.limit;
  if (limit !== undefined && limit <= 0) {
    return;
  }

  let seenRecords = 0;
  let yieldedRecords = 0;

  for await (const { line, lineNo } of readNonEmptyLines(input.path)) {
    if (seenRecords < offset) {
      seenRecords++;
      continue;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch (error) {
      throw new InputDatasetParseError(
        `Failed to parse JSONL input file ${input.path} at line ${lineNo}`,
        { cause: error },
      );
    }

    let record: unknown;
    if (input.remap) {
      try {
        record = remapInputRecord(parsed, input.remap, yieldedRecords + 1);
      } catch (error) {
        if (error instanceof InputDatasetRemapError) {
          throw error;
        }
        throw new InputDatasetRemapError(
          "Failed to remap input dataset records",
          { cause: error },
        );
      }
    } else {
      record = parsed;
    }

    yield record;
    yieldedRecords++;
    seenRecords++;
    if (limit !== undefined && yieldedRecords >= limit) {
      break;
    }
  }
}

export async function countInputDatasetRecords(
  input: PipelineInputConfig,
): Promise<number> {
  const format = input.format ?? inferInputFormat(input.path);
  if (format === "json") {
    const fileText = await Deno.readTextFile(input.path);
    return applyRecordSlice(parseJsonArray(fileText, input.path), input).length;
  }

  const offset = input.offset ?? 0;
  const limit = input.limit;
  if (limit !== undefined && limit <= 0) {
    return 0;
  }

  let seenRecords = 0;
  let countedRecords = 0;

  for await (const { line } of readNonEmptyLines(input.path)) {
    if (!line) continue;
    if (seenRecords >= offset) {
      countedRecords++;
      if (limit !== undefined && countedRecords >= limit) {
        break;
      }
    }
    seenRecords++;
  }

  return countedRecords;
}

export async function loadInputDataset(
  input: PipelineInputConfig,
): Promise<{
  format: "json" | "jsonl";
  records: unknown[];
}> {
  const format = input.format ?? inferInputFormat(input.path);
  const records = await (() => {
    if (format === "json") {
      return Deno.readTextFile(input.path).then((fileText) =>
        applyRecordSlice(parseJsonArray(fileText, input.path), input)
      );
    }
    if (input.readMode === "stream") {
      return parseJsonlStreamed(input.path, input);
    }
    return Deno.readTextFile(input.path).then((fileText) =>
      parseJsonl(fileText, input.path, input)
    );
  })();

  if (!input.remap) {
    return {
      format,
      records,
    };
  }

  try {
    return {
      format,
      records: remapInputDataset(records, input.remap),
    };
  } catch (error) {
    if (error instanceof InputDatasetRemapError) {
      throw error;
    }
    throw new InputDatasetRemapError(
      "Failed to remap input dataset records",
      { cause: error },
    );
  }
}
