import { TxtProgressBar } from "./TxtProgress.ts";
import type {
  StageExecutionInfo,
  StageExecutionProgressEvent,
  StageExecutionWarning,
} from "./StageExecutionEngine.ts";

export type ConsoleMode = "quiet" | "summary" | "warnings" | "full";

export interface CliReporterOptions {
  consoleMode: ConsoleMode;
  progressEnabled: boolean;
  showThoughts: boolean;
}

type IntervalId = number | ReturnType<typeof globalThis.setInterval>;

interface CliReporterIo {
  writeStdoutLine?: (line: string) => void;
  writeStdoutRaw?: (text: string) => void;
  writeStderrLine?: (line: string) => void;
  writeStderrRaw?: (text: string) => void;
  now?: () => number;
  setInterval?: (callback: () => void, delayMs: number) => IntervalId;
  clearInterval?: (id: IntervalId) => void;
}

const SHARED_ENCODER = new TextEncoder();

function writeAllSync(
  writer: { writeSync(p: Uint8Array): number },
  text: string,
): void {
  const bytes = SHARED_ENCODER.encode(text);
  let offset = 0;
  while (offset < bytes.length) {
    const written = writer.writeSync(bytes.subarray(offset));
    if (written <= 0) break;
    offset += written;
  }
}

function formatDuration(durationMs: number): string {
  const totalSeconds = Math.max(0, Math.floor(durationMs / 1000));
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;

  if (hours > 0) {
    return `${String(hours).padStart(2, "0")}:${
      String(minutes).padStart(2, "0")
    }:${String(seconds).padStart(2, "0")}`;
  }

  return `${String(minutes).padStart(2, "0")}:${
    String(seconds).padStart(2, "0")
  }`;
}

function formatPct(value: number): string {
  return `${value.toFixed(2)}%`;
}

function normalizeConsoleText(text: string): string {
  return text.replace(/\r\n/g, "\n").replace(/\r/g, "\n");
}

const UNKNOWN_TOTAL_PROGRESS_WINDOW = 15;

function progressBarStateForEvent(
  event: StageExecutionProgressEvent,
): { max: number; value: number } {
  if (event.total !== undefined) {
    return {
      max: Math.max(event.total, 1),
      value: event.current,
    };
  }

  return {
    max: UNKNOWN_TOTAL_PROGRESS_WINDOW,
    value: event.current % UNKNOWN_TOTAL_PROGRESS_WINDOW,
  };
}

function formatWarningLocation(warning: StageExecutionWarning): string {
  const parts = [
    `stage=${warning.stageIdentifier}`,
  ];

  if (warning.recordIndex !== undefined) {
    parts.push(`record=${warning.recordIndex}`);
  }

  if (warning.turnIndex !== undefined) {
    parts.push(`turn=${warning.turnIndex}`);
  }

  if (warning.attempt !== undefined) {
    parts.push(`attempt=${warning.attempt}`);
  }

  parts.push(`kind=${warning.kind}`);
  if (warning.validatorName?.trim()) {
    parts.push(`validator=${warning.validatorName.trim()}`);
  }
  return parts.join(" ");
}

function formatInfoLocation(info: StageExecutionInfo): string {
  const parts = [
    `stage=${info.stageIdentifier}`,
  ];

  if (info.recordIndex !== undefined) {
    parts.push(`record=${info.recordIndex}`);
  }

  if (info.turnIndex !== undefined) {
    parts.push(`turn=${info.turnIndex}`);
  }

  if (info.attempt !== undefined) {
    parts.push(`attempt=${info.attempt}`);
  }

  parts.push(`kind=${info.kind}`);
  return parts.join(" ");
}

export class CliReporter {
  private readonly stdoutLine: (line: string) => void;
  private readonly stdoutRaw: (text: string) => void;
  private readonly stderrLine: (line: string) => void;
  private readonly stderrRaw: (text: string) => void;
  private readonly now: () => number;
  private readonly scheduleInterval: (
    callback: () => void,
    delayMs: number,
  ) => IntervalId;
  private readonly cancelInterval: (id: IntervalId) => void;
  private startedAt = 0;
  private progressBar?: TxtProgressBar;
  private lastProgressRender = 0;
  private activeProgressLine = "";
  private progressStageKey = "";
  private startupPulseTimer?: IntervalId;
  private startupPulseStep = 0;

  constructor(
    private readonly options: CliReporterOptions,
    io: CliReporterIo = {},
  ) {
    const writeStdoutLine = io.writeStdoutLine ??
      ((line: string) => console.log(line));
    const writeStderrLine = io.writeStderrLine ??
      ((line: string) => console.error(line));
    this.stdoutLine = (line) => writeStdoutLine(normalizeConsoleText(line));
    this.stdoutRaw = io.writeStdoutRaw ?? ((text) => {
      writeAllSync(Deno.stdout, text);
    });
    this.stderrLine = (line) => writeStderrLine(normalizeConsoleText(line));
    this.stderrRaw = io.writeStderrRaw ?? ((text) => {
      writeAllSync(Deno.stderr, text);
    });
    this.now = io.now ?? (() => Date.now());
    this.scheduleInterval = io.setInterval ??
      ((callback, delayMs) => globalThis.setInterval(callback, delayMs));
    this.cancelInterval = io.clearInterval ??
      ((id) => globalThis.clearInterval(id));
  }

  dispose(): void {
    this.stopStartupPulse();
  }

  private shouldPrintSummaries(): boolean {
    return this.options.consoleMode === "summary" ||
      this.options.consoleMode === "warnings";
  }

  private writeProgress(text: string, final = false): void {
    const padded = text.length >= this.activeProgressLine.length
      ? text
      : text + " ".repeat(this.activeProgressLine.length - text.length);
    const suffix = final ? "\n" : "";
    this.stdoutRaw(`\r${padded}${suffix}`);
    this.activeProgressLine = final ? "" : padded;
  }

  private clearProgressIfNeeded(): void {
    if (!this.activeProgressLine) return;
    const clearSpaces = " ".repeat(this.activeProgressLine.length);
    this.stdoutRaw(`\r${clearSpaces}\r`);
    this.activeProgressLine = "";
  }

  private renderStartupPulse(): void {
    if (
      !this.options.progressEnabled ||
      this.options.consoleMode === "quiet" ||
      this.options.consoleMode === "full"
    ) {
      return;
    }

    this.startupPulseStep = (this.startupPulseStep % 3) + 1;
    this.writeProgress(`starting${".".repeat(this.startupPulseStep)}`, false);
  }

  private startStartupPulse(): void {
    this.stopStartupPulse();
    if (
      !this.options.progressEnabled ||
      this.options.consoleMode === "quiet" ||
      this.options.consoleMode === "full"
    ) {
      return;
    }

    this.startupPulseStep = 0;
    this.renderStartupPulse();
    this.startupPulseTimer = this.scheduleInterval(() => {
      this.renderStartupPulse();
    }, 600);
  }

  private stopStartupPulse(): void {
    if (this.startupPulseTimer === undefined) return;
    this.cancelInterval(this.startupPulseTimer);
    this.startupPulseTimer = undefined;
  }

  startRun(input: {
    pipelineName?: string;
    pipelinePath: string;
    model: string;
    provider?: string;
    endpoint?: string;
    inputPath?: string;
    inputRecordCount?: number;
    outputJsonlPath: string;
    stageCount: number;
    firstStageMode?: string;
  }): void {
    this.startedAt = this.now();
    if (this.shouldPrintSummaries()) {
      const runName = input.pipelineName?.trim() || input.pipelinePath;
      this.stdoutLine(`Running ${runName}`);

      const modePart = input.stageCount === 1 && input.firstStageMode
        ? ` mode=${input.firstStageMode}`
        : "";
      this.stdoutLine(
        `model=${input.model}${
          input.provider ? ` provider=${input.provider}` : ""
        }${input.endpoint ? ` endpoint=${input.endpoint}` : ""}${modePart}`,
      );

      const inputSummary = input.inputPath
        ? `input=${input.inputPath}${
          input.inputRecordCount !== undefined
            ? ` records=${input.inputRecordCount}`
            : ""
        } `
        : "";
      this.stdoutLine(
        `${inputSummary}output=${input.outputJsonlPath} stages=${input.stageCount}`,
      );
    }

    this.startStartupPulse();
  }

  onProgress(event: StageExecutionProgressEvent): void {
    if (
      !this.options.progressEnabled ||
      this.options.consoleMode === "quiet" ||
      this.options.consoleMode === "full"
    ) {
      return;
    }

    if (this.startedAt === 0) {
      this.startedAt = this.now();
    }

    this.stopStartupPulse();

    const now = this.now();
    const stageKey = `${event.stageIdentifier}:${event.stageIndex}:${
      event.total ?? 0
    }`;
    const isCompleted = event.total !== undefined &&
      event.current >= event.total;
    if (
      this.activeProgressLine &&
      stageKey === this.progressStageKey &&
      now - this.lastProgressRender < 100 &&
      !isCompleted
    ) {
      return;
    }

    if (!this.progressBar || stageKey !== this.progressStageKey) {
      const progressState = progressBarStateForEvent(event);
      this.progressBar = new TxtProgressBar({
        max: progressState.max,
        value: progressState.value,
      });
      this.progressStageKey = stageKey;
    } else {
      this.progressBar.update(progressBarStateForEvent(event).value);
    }

    const elapsed = formatDuration(now - this.startedAt);
    const progressSummary = event.total !== undefined
      ? `${event.current}/${event.total}`
      : `${event.current}`;

    if (isCompleted) {
      this.writeProgress(
        `[${event.stageIdentifier}] ${progressSummary}  warnings=${event.warningsSoFar}  ${elapsed}  complete`,
        true,
      );
      this.progressStageKey = "";
      this.progressBar = undefined;
      this.lastProgressRender = now;
      return;
    }

    const line =
      `[${event.stageIdentifier}] ${progressSummary}  warnings=${event.warningsSoFar}  ${elapsed}  ${this.progressBar.get()}`;
    this.writeProgress(line, false);
    this.lastProgressRender = now;
  }

  printWarnings(warnings: StageExecutionWarning[]): void {
    for (const warning of warnings) {
      this.onWarning(warning);
    }
  }

  onWarning(warning: StageExecutionWarning): void {
    if (this.options.consoleMode !== "warnings") return;
    this.stopStartupPulse();
    this.clearProgressIfNeeded();
    this.stdoutLine(`WARN ${formatWarningLocation(warning)}`);
    this.stdoutLine(`  ${warning.message}`);
  }

  onInfo(info: StageExecutionInfo): void {
    if (
      this.options.consoleMode !== "summary" &&
      this.options.consoleMode !== "warnings"
    ) {
      return;
    }
    this.stopStartupPulse();
    this.clearProgressIfNeeded();
    this.stdoutLine(`INFO ${formatInfoLocation(info)}`);
    this.stdoutLine(`  ${info.message}`);
  }

  onThoughts(thoughts: string): void {
    if (!this.options.showThoughts || !thoughts.trim()) return;
    if (this.options.consoleMode === "quiet") return;
    this.stopStartupPulse();
    this.clearProgressIfNeeded();
    if (this.options.consoleMode === "full") {
      // Keep stdout strictly valid JSON in --console full mode.
      this.stderrLine("Model thoughts:");
      this.stderrLine(thoughts);
      return;
    }
    this.stdoutLine("Model thoughts:");
    this.stdoutLine(thoughts);
  }

  finishSuccess(input: {
    outputJsonlPath: string;
    reportPath: string;
    warningsCount: number;
    durationMs: number;
    stageMeta?: Record<string, {
      sampleCount: number;
      successCount: number;
      failureCount: number;
      warningCount: number;
      successRatePct: number;
      failureRatePct: number;
      warningRatePct: number;
    }>;
  }): void {
    this.stopStartupPulse();
    this.clearProgressIfNeeded();
    if (!this.shouldPrintSummaries()) return;
    this.stdoutLine("Done");
    this.stdoutLine(`output=${input.outputJsonlPath}`);
    this.stdoutLine(`report=${input.reportPath}`);
    this.stdoutLine(`warnings=${input.warningsCount}`);
    if (input.stageMeta) {
      for (const [stageKey, meta] of Object.entries(input.stageMeta)) {
        this.stdoutLine(
          `${stageKey}: ${formatPct(meta.successRatePct)} success, ${
            formatPct(meta.failureRatePct)
          } fail, ${
            formatPct(meta.warningRatePct)
          } warn, samples=${meta.sampleCount}`,
        );
      }
    }
    this.stdoutLine(`duration=${(input.durationMs / 1000).toFixed(1)}s`);
  }

  finishFailure(input: {
    errorType: string;
    reportPath: string;
    durationMs: number;
    hint?: string;
    label?: string;
  }): void {
    this.stopStartupPulse();
    this.clearProgressIfNeeded();
    if (this.options.consoleMode === "full") return;
    const label = input.label ?? "Failed";
    if (this.options.consoleMode === "quiet") {
      this.stderrLine(label);
      this.stderrLine(`report=${input.reportPath}`);
      return;
    }

    this.stderrLine(label);
    this.stderrLine(`errorType=${input.errorType}`);
    if (input.hint?.trim()) {
      this.stderrLine(`hint=${input.hint.trim()}`);
    }
    this.stderrLine(`report=${input.reportPath}`);
    this.stderrLine(`duration=${(input.durationMs / 1000).toFixed(1)}s`);
  }

  printFullReport(reportJson: string, isError = false): void {
    this.stopStartupPulse();
    this.clearProgressIfNeeded();
    if (isError) {
      this.stderrRaw(`${reportJson}\n`);
      return;
    }
    this.stdoutRaw(`${reportJson}\n`);
  }
}
