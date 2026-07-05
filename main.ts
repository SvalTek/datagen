import {
  loadPipelineFromFile,
  PipelineParseError,
  PipelineValidationError,
} from "./lib/PipelineLoader.ts";
import { type CompletionSettings } from "./lib/ChatSession.ts";
import {
  InputDatasetParseError,
  InputDatasetRemapError,
  InputDatasetValidationError,
} from "./lib/InputDatasetLoader.ts";
import { CliReporter, type ConsoleMode } from "./lib/CliReporter.ts";
import type {
  ChatTemplateSource,
  CompletionMode,
  PipelineProvider,
} from "./structures/TaskSchema.ts";
import { executeWorkflowFile } from "./lib/WorkflowRuntime.ts";

const EXIT_OK = 0;
const EXIT_USAGE_OR_CONFIG_ERROR = 2;
const EXIT_STAGE_EXECUTION_FAILED = 3;
const EXIT_INTERRUPTED = 130;

interface CliOptions {
  pipelinePath: string;
  consoleMode: ConsoleMode;
  progressEnabled?: boolean;
  showThoughts: boolean;
  model?: string;
  apiKey?: string;
  httpReferer?: string;
  xTitle?: string;
  outputPath?: string;
  outputDir?: string;
  contextInline?: string;
  contextFilePath?: string;
  endpoint?: string;
  provider?: PipelineProvider;
  completionOptions?: CompletionSettings;
  parallelism?: number;
  resumePath?: string;
  checkpointEvery?: number;
  completionMode?: CompletionMode;
  chatTemplate?: string | ChatTemplateSource;
}

type CliParseResult =
  | { ok: true; options: CliOptions }
  | { ok: false; message: string; showUsage: boolean };

function usage(): string {
  return [
    "Usage:",
    "  deno run -A main.ts <pipeline.yml> [options]",
    "",
    "Options:",
    "  --model <name>          Model identifier (or DATAGEN_MODEL / OLLAMA_MODEL env var)",
    "  --api-key <token>       API key for OpenAI-compatible auth header",
    "  --http-referer <url>    HTTP-Referer header value for provider attribution",
    "  --x-title <name>        X-Title header value for provider attribution",
    "  --out <path>            Write full run report JSON to file",
    "  --output-dir <path>     Directory for final JSONL output (overrides pipeline outputDir)",
    "  --context <json>        Initial context payload as inline JSON",
    "  --context-file <path>   Initial context payload from JSON file",
    "  --endpoint <url>        OpenAI-compatible base URL (or DATAGEN_OPENAI_ENDPOINT env var)",
    "  --provider <name>       Provider: openai or ollama (or DATAGEN_PROVIDER env var)",
    "  --max-tokens <number>   Completion max tokens",
    "  --temperature <number>  Completion temperature",
    "  --num-ctx <number>      Completion context window where supported",
    "  --top-p <number>        Completion top-p / nucleus sampling",
    "  --top-k <number>        Completion top-k sampling limit",
    "  --min-p <number>        Completion min-p sampling threshold",
    "  --parallelism <number>  Max parallel workers for iter/record_transform stages",
    "  --resume <path>         Resume from checkpoint JSON path",
    "  --checkpoint-every <n>  Write checkpoint every N processed records (streaming runs)",
    "  --console <mode>        Console output mode: summary, warnings, quiet, full",
    "  --progress              Force live progress display on",
    "  --no-progress           Disable live progress display",
    "  --completion-mode <mode> Completion mode: chat or text (default: chat)",
    "  --chat-template <val>    Chat template: built-in name (chatml, llama3, mistral), inline code, or file:path",
    "  --show-thoughts         Show model reasoning/thoughts in terminal output",
    "  --help                  Show this help",
  ].join("\n");
}

function parseNumberArg(raw: string, flagName: string): number | string {
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) {
    return `Invalid value for ${flagName}: ${raw}`;
  }
  return parsed;
}

function parseCliArgs(args: string[]): CliParseResult {
  if (args.includes("--help")) {
    return { ok: false, message: usage(), showUsage: false };
  }

  let pipelinePath: string | undefined;
  const options: CliOptions = {
    pipelinePath: "",
    consoleMode: "summary",
    showThoughts: false,
  };

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];

    if (!arg.startsWith("--")) {
      if (pipelinePath) {
        return {
          ok: false,
          message: `Unexpected positional argument: ${arg}`,
          showUsage: true,
        };
      }
      pipelinePath = arg;
      continue;
    }

    const takeValue = (): string | null => {
      const value = args[i + 1];
      if (!value || value.startsWith("--")) {
        return null;
      }
      i++;
      return value;
    };

    switch (arg) {
      case "--model": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --model",
            showUsage: true,
          };
        }
        options.model = value;
        break;
      }
      case "--console": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --console",
            showUsage: true,
          };
        }
        if (
          value !== "summary" && value !== "warnings" && value !== "quiet" &&
          value !== "full"
        ) {
          return {
            ok: false,
            message:
              "Invalid value for --console. Expected one of: summary, warnings, quiet, full",
            showUsage: true,
          };
        }
        options.consoleMode = value;
        break;
      }
      case "--progress":
        options.progressEnabled = true;
        break;
      case "--no-progress":
        options.progressEnabled = false;
        break;
      case "--show-thoughts":
        options.showThoughts = true;
        break;
      case "--api-key": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --api-key",
            showUsage: true,
          };
        }
        options.apiKey = value;
        break;
      }
      case "--http-referer": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --http-referer",
            showUsage: true,
          };
        }
        options.httpReferer = value;
        break;
      }
      case "--x-title": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --x-title",
            showUsage: true,
          };
        }
        options.xTitle = value;
        break;
      }
      case "--out": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --out",
            showUsage: true,
          };
        }
        options.outputPath = value;
        break;
      }
      case "--context": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --context",
            showUsage: true,
          };
        }
        options.contextInline = value;
        break;
      }
      case "--context-file": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --context-file",
            showUsage: true,
          };
        }
        options.contextFilePath = value;
        break;
      }
      case "--output-dir": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --output-dir",
            showUsage: true,
          };
        }
        options.outputDir = value;
        break;
      }
      case "--endpoint": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --endpoint",
            showUsage: true,
          };
        }
        options.endpoint = value;
        break;
      }
      case "--provider": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --provider",
            showUsage: true,
          };
        }
        if (value !== "openai" && value !== "ollama") {
          return {
            ok: false,
            message:
              "Invalid value for --provider. Expected one of: openai, ollama",
            showUsage: true,
          };
        }
        options.provider = value;
        break;
      }
      case "--max-tokens": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --max-tokens",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--max-tokens");
        if (typeof parsed === "string") {
          return { ok: false, message: parsed, showUsage: true };
        }
        options.completionOptions = {
          ...options.completionOptions,
          max_tokens: parsed,
        };
        break;
      }
      case "--temperature": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --temperature",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--temperature");
        if (typeof parsed === "string") {
          return { ok: false, message: parsed, showUsage: true };
        }
        options.completionOptions = {
          ...options.completionOptions,
          temperature: parsed,
        };
        break;
      }
      case "--num-ctx": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --num-ctx",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--num-ctx");
        if (
          typeof parsed === "string" || !Number.isInteger(parsed) || parsed < 0
        ) {
          return {
            ok: false,
            message: "Invalid value for --num-ctx. Expected integer >= 0",
            showUsage: true,
          };
        }
        options.completionOptions = {
          ...options.completionOptions,
          num_ctx: parsed,
        };
        break;
      }
      case "--top-p": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --top-p",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--top-p");
        if (typeof parsed === "string") {
          return { ok: false, message: parsed, showUsage: true };
        }
        options.completionOptions = {
          ...options.completionOptions,
          top_p: parsed,
        };
        break;
      }
      case "--top-k": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --top-k",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--top-k");
        if (
          typeof parsed === "string" || !Number.isInteger(parsed) || parsed < 0
        ) {
          return {
            ok: false,
            message: "Invalid value for --top-k. Expected integer >= 0",
            showUsage: true,
          };
        }
        options.completionOptions = {
          ...options.completionOptions,
          top_k: parsed,
        };
        break;
      }
      case "--min-p": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --min-p",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--min-p");
        if (typeof parsed === "string") {
          return { ok: false, message: parsed, showUsage: true };
        }
        options.completionOptions = {
          ...options.completionOptions,
          min_p: parsed,
        };
        break;
      }
      case "--completion-mode": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --completion-mode",
            showUsage: true,
          };
        }
        if (value !== "chat" && value !== "text") {
          return {
            ok: false,
            message:
              "Invalid value for --completion-mode. Expected one of: chat, text",
            showUsage: true,
          };
        }
        options.completionMode = value;
        break;
      }
      case "--chat-template": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --chat-template",
            showUsage: true,
          };
        }
        if (value.startsWith("file:")) {
          options.chatTemplate = { source: "file", filePath: value.slice(5) };
        } else if (value.startsWith("named:")) {
          options.chatTemplate = { source: "named", name: value.slice(6) };
        } else {
          options.chatTemplate = value;
        }
        break;
      }
      case "--parallelism": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --parallelism",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--parallelism");
        if (
          typeof parsed === "string" || !Number.isInteger(parsed) || parsed < 1
        ) {
          return {
            ok: false,
            message: "Invalid value for --parallelism. Expected integer >= 1",
            showUsage: true,
          };
        }
        options.parallelism = parsed;
        break;
      }
      case "--resume": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --resume",
            showUsage: true,
          };
        }
        options.resumePath = value;
        break;
      }
      case "--checkpoint-every": {
        const value = takeValue();
        if (!value) {
          return {
            ok: false,
            message: "Missing value for --checkpoint-every",
            showUsage: true,
          };
        }
        const parsed = parseNumberArg(value, "--checkpoint-every");
        if (
          typeof parsed === "string" || !Number.isInteger(parsed) || parsed < 1
        ) {
          return {
            ok: false,
            message:
              "Invalid value for --checkpoint-every. Expected integer >= 1",
            showUsage: true,
          };
        }
        options.checkpointEvery = parsed;
        break;
      }
      default:
        return { ok: false, message: `Unknown flag: ${arg}`, showUsage: true };
    }
  }

  if (!pipelinePath) {
    return {
      ok: false,
      message: "Missing required pipeline YAML path",
      showUsage: true,
    };
  }

  options.pipelinePath = pipelinePath;
  return { ok: true, options };
}

function toErrorDetail(error: unknown): Record<string, unknown> {
  if (error instanceof Error) {
    return {
      name: error.name,
      message: error.message,
    };
  }
  return { message: String(error) };
}

function classifyTopLevelError(error: unknown): {
  errorType: string;
  hint?: string;
} {
  const detail = toErrorDetail(error);
  const message = String(detail.message ?? "").toLowerCase();

  if (
    message.includes("api key env") ||
    message.includes("http 401") ||
    message.includes("http 403") ||
    message.includes("unauthorized") ||
    message.includes("forbidden") ||
    message.includes("authentication")
  ) {
    return {
      errorType: "AuthenticationError",
      hint:
        "Check whether your API token is missing, expired, or not exported into the expected env var.",
    };
  }

  return { errorType: "RuntimeError" };
}

function stringifyJson(value: unknown): string {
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

function resolveProgressEnabled(options: CliOptions): boolean {
  if (options.progressEnabled !== undefined) {
    return options.progressEnabled;
  }

  return options.consoleMode === "summary" ||
    options.consoleMode === "warnings";
}

async function resolveInitialContext(
  contextInline?: string,
  contextFilePath?: string,
): Promise<unknown> {
  if (contextInline && contextFilePath) {
    throw new Error("Use either --context or --context-file, not both");
  }

  if (contextInline) {
    return JSON.parse(contextInline);
  }

  if (contextFilePath) {
    const fileText = await Deno.readTextFile(contextFilePath);
    return JSON.parse(fileText);
  }

  return undefined;
}

function resolveTaskName(
  pipelineName: string | undefined,
  pipelinePath: string,
): string {
  if (pipelineName?.trim()) {
    const trimmed = pipelineName.trim();
    if (/[\\/]/.test(trimmed)) {
      return "task";
    }
    return trimmed;
  }
  const pathParts = pipelinePath.split(/[/\\]/);
  const fileName = pathParts[pathParts.length - 1] || "task";
  return fileName.replace(/\.[^.]+$/, "") || "task";
}

function ensureParentDir(path: string): Promise<void> {
  const parent = path.replace(/[\\/][^\\/]+$/, "");
  return Deno.mkdir(parent, { recursive: true }).catch(() => {});
}

export async function runMain(args: string[]): Promise<number> {
  const parsed = parseCliArgs(args);
  if (!parsed.ok) {
    console.error(parsed.message);
    if (parsed.showUsage) console.error(`\n${usage()}`);
    return parsed.message === usage() ? EXIT_OK : EXIT_USAGE_OR_CONFIG_ERROR;
  }

  const { options } = parsed;
  const reporter = new CliReporter({
    consoleMode: options.consoleMode,
    progressEnabled: resolveProgressEnabled(options),
    showThoughts: options.showThoughts,
  });
  const fallbackModel = options.model ?? Deno.env.get("DATAGEN_MODEL") ??
    Deno.env.get("OLLAMA_MODEL");

  let initialContext: unknown;
  try {
    initialContext = await resolveInitialContext(
      options.contextInline,
      options.contextFilePath,
    );
  } catch (error) {
    console.error(
      `Failed to load initial context: ${toErrorDetail(error).message}`,
    );
    return EXIT_USAGE_OR_CONFIG_ERROR;
  }

  const startedAt = new Date();
  const abortController = new AbortController();
  let interruptCount = 0;
  const onInterrupt = () => {
    interruptCount++;
    if (interruptCount === 1) {
      console.error(
        "Interrupt received; finishing current operation and writing report...",
      );
      abortController.abort();
      return;
    }
    console.error("Second interrupt received; exiting immediately.");
    Deno.exit(EXIT_INTERRUPTED);
  };
  try {
    Deno.addSignalListener("SIGINT", onInterrupt);
  } catch {
    // Some embedded/test runtimes may not support signal listeners.
  }

  let reportPath = options.outputPath;
  let loadedPipelineName: string | undefined;
  let loadedPipelineOutputDir: string | undefined;

  try {
    const loadedPipeline = await loadPipelineFromFile(options.pipelinePath);
    loadedPipelineName = loadedPipeline.name;
    loadedPipelineOutputDir = loadedPipeline.outputDir;

    const run = await executeWorkflowFile({
      pipelinePath: options.pipelinePath,
      overrides: {
        model: options.model,
        apiKey: options.apiKey,
        httpReferer: options.httpReferer,
        xTitle: options.xTitle,
        outputPath: options.outputPath,
        outputDir: options.outputDir,
        endpoint: options.endpoint,
        provider: options.provider,
        completionOptions: options.completionOptions,
        parallelism: options.parallelism,
        resumePath: options.resumePath,
        checkpointEvery: options.checkpointEvery,
        completionMode: options.completionMode,
        chatTemplate: options.chatTemplate,
      },
      initialContext,
      showThoughts: options.showThoughts,
      reporter,
      allowStreaming: true,
      writeArtifacts: true,
      abortSignal: abortController.signal,
    });
    reportPath = run.reportPath;
    if (options.consoleMode !== "warnings") {
      reporter.printWarnings(run.warnings);
    }
    reporter.finishSuccess({
      outputJsonlPath: run.outputJsonlPath,
      reportPath: run.reportPath,
      warningsCount: run.warnings.length,
      durationMs: run.durationMs,
      stageMeta: run.result.stageMeta,
    });
    if (options.consoleMode === "full") {
      reporter.printFullReport(run.reportJson);
    }
    return run.result.failedStage?.error.kind === "interrupted"
      ? EXIT_INTERRUPTED
      : run.result.ok
      ? EXIT_OK
      : EXIT_STAGE_EXECUTION_FAILED;
  } catch (error) {
    const endedAt = new Date();
    const classifiedRuntimeError = classifyTopLevelError(error);
    const errorType = error instanceof PipelineParseError
      ? "PipelineParseError"
      : error instanceof PipelineValidationError
      ? "PipelineValidationError"
      : error instanceof InputDatasetParseError
      ? "InputDatasetParseError"
      : error instanceof InputDatasetValidationError
      ? "InputDatasetValidationError"
      : error instanceof InputDatasetRemapError
      ? "InputDatasetRemapError"
      : classifiedRuntimeError.errorType;

    if (!loadedPipelineName || !loadedPipelineOutputDir) {
      try {
        const pipeline = await loadPipelineFromFile(options.pipelinePath);
        loadedPipelineName = pipeline.name;
        loadedPipelineOutputDir = pipeline.outputDir;
      } catch {
        // Keep fallback below when pipeline cannot be loaded.
      }
    }
    reportPath ??= (() => {
      const outputDir = options.outputDir ?? loadedPipelineOutputDir ??
        "./output";
      const taskName = resolveTaskName(
        loadedPipelineName,
        options.pipelinePath,
      );
      return `${outputDir.replace(/[\\/]+$/, "")}/${taskName}.report.json`;
    })();
    await ensureParentDir(reportPath);

    const failureReport = stringifyJson({
      ok: false,
      errorType,
      errorHint: classifiedRuntimeError.hint,
      error: toErrorDetail(error),
      pipeline: {
        source: options.pipelinePath,
        name: loadedPipelineName,
      },
      model: fallbackModel,
      startedAt: startedAt.toISOString(),
      endedAt: endedAt.toISOString(),
      durationMs: endedAt.getTime() - startedAt.getTime(),
    });

    await Deno.writeTextFile(reportPath, failureReport);
    reporter.finishFailure({
      errorType,
      hint: classifiedRuntimeError.hint,
      reportPath,
      durationMs: endedAt.getTime() - startedAt.getTime(),
    });
    if (options.consoleMode === "full") {
      reporter.printFullReport(failureReport, true);
    }
    return EXIT_USAGE_OR_CONFIG_ERROR;
  } finally {
    try {
      Deno.removeSignalListener("SIGINT", onInterrupt);
    } catch {
      // Ignore runtimes that did not register the listener.
    }
  }
}

if (import.meta.main) {
  const code = await runMain(Deno.args);
  Deno.exit(code);
}
