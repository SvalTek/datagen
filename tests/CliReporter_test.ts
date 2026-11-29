import { assertEquals, assertStringIncludes } from "@std/assert";
import { CliReporter } from "../lib/CliReporter.ts";

function makeReporter(
  options: ConstructorParameters<typeof CliReporter>[0],
): {
  reporter: CliReporter;
  stdout: string[];
  stderr: string[];
  rawStdout: string[];
  rawStderr: string[];
  tickStartupPulse: () => void;
} {
  const stdout: string[] = [];
  const stderr: string[] = [];
  const rawStdout: string[] = [];
  const rawStderr: string[] = [];
  let nextTimerId = 1;
  const intervals = new Map<unknown, () => void>();
  const reporter = new CliReporter(options, {
    writeStdoutLine: (line) => stdout.push(line),
    writeStderrLine: (line) => stderr.push(line),
    writeStdoutRaw: (text) => rawStdout.push(text),
    writeStderrRaw: (text) => rawStderr.push(text),
    now: () => 0,
    setInterval: (callback) => {
      const id = nextTimerId++;
      intervals.set(id, callback);
      return id;
    },
    clearInterval: (id) => {
      intervals.delete(id);
    },
  });
  return {
    reporter,
    stdout,
    stderr,
    rawStdout,
    rawStderr,
    tickStartupPulse: () => {
      for (const callback of intervals.values()) {
        callback();
      }
    },
  };
}

Deno.test("CliReporter summary mode prints start and finish summaries", () => {
  const { reporter, stdout } = makeReporter({
    consoleMode: "summary",
    progressEnabled: false,
    showThoughts: false,
  });

  reporter.startRun({
    pipelineName: "demo",
    pipelinePath: "demo.pipeline.yaml",
    model: "mock-model",
    endpoint: "http://localhost:11434/",
    inputPath: "./data/input.jsonl",
    inputRecordCount: 2,
    outputJsonlPath: "./tests/outputs/demo.jsonl",
    stageCount: 1,
    firstStageMode: "record_transform",
  });
  reporter.finishSuccess({
    outputJsonlPath: "./tests/outputs/demo.jsonl",
    reportPath: "./tests/outputs/demo.report.json",
    warningsCount: 3,
    durationMs: 1234,
    stageMeta: {
      rewrite: {
        sampleCount: 100,
        successCount: 96,
        failureCount: 4,
        warningCount: 4,
        successRatePct: 96,
        failureRatePct: 4,
        warningRatePct: 4,
      },
    },
  });

  assertEquals(stdout[0], "Running demo");
  assertStringIncludes(stdout[1], "model=mock-model");
  assertStringIncludes(stdout[2], "output=./tests/outputs/demo.jsonl");
  assertEquals(stdout[3], "Done");
  assertEquals(stdout[4], "output=./tests/outputs/demo.jsonl");
  assertEquals(stdout[5], "report=./tests/outputs/demo.report.json");
  assertEquals(stdout[6], "warnings=3");
  assertEquals(
    stdout[7],
    "rewrite: 96.00% success, 4.00% fail, 4.00% warn, samples=100",
  );
});

Deno.test("CliReporter failure summary can print an auth hint", () => {
  const { reporter, stderr } = makeReporter({
    consoleMode: "summary",
    progressEnabled: false,
    showThoughts: false,
  });

  reporter.finishFailure({
    errorType: "AuthenticationError",
    hint: "Check whether your API token or apiKeyEnv variable is missing.",
    reportPath: "./tests/outputs/demo.report.json",
    durationMs: 250,
  });

  assertEquals(stderr[0], "Failed");
  assertEquals(stderr[1], "errorType=AuthenticationError");
  assertEquals(
    stderr[2],
    "hint=Check whether your API token or apiKeyEnv variable is missing.",
  );
  assertEquals(stderr[3], "report=./tests/outputs/demo.report.json");
});

Deno.test("CliReporter warnings mode prints compact warning lines", () => {
  const { reporter, stdout } = makeReporter({
    consoleMode: "warnings",
    progressEnabled: false,
    showThoughts: false,
  });

  reporter.printWarnings([{
    stageIdentifier: "rewrite",
    stageIndex: 0,
    recordIndex: 4,
    turnIndex: 1,
    attempt: 2,
    maxAttempts: 2,
    kind: "validator_mismatch.min_similarity_to_ref",
    validatorName: "semantic_anchor",
    message: "Value must contain <think>",
  }]);

  assertEquals(
    stdout[0],
    "WARN stage=rewrite record=4 turn=1 attempt=2 kind=validator_mismatch.min_similarity_to_ref validator=semantic_anchor",
  );
  assertEquals(stdout[1], "  Value must contain <think>");
});

Deno.test("CliReporter summary mode prints compact info lines", () => {
  const { reporter, stdout } = makeReporter({
    consoleMode: "summary",
    progressEnabled: false,
    showThoughts: false,
  });

  reporter.onInfo({
    stageIdentifier: "rewrite",
    stageIndex: 0,
    recordIndex: 4,
    turnIndex: 1,
    kind: "lua.fixed_inline_think",
    message: "Fixed inline think block in postprocess.",
  });

  assertEquals(
    stdout[0],
    "INFO stage=rewrite record=4 turn=1 kind=lua.fixed_inline_think",
  );
  assertEquals(stdout[1], "  Fixed inline think block in postprocess.");
});

Deno.test("CliReporter normalizes carriage returns in line-based console output", () => {
  const { reporter, stdout } = makeReporter({
    consoleMode: "warnings",
    progressEnabled: false,
    showThoughts: false,
  });

  reporter.onWarning({
    stageIdentifier: "rewrite",
    stageIndex: 0,
    recordIndex: 2,
    kind: "lua.custom_warning",
    message: "first line\rsecond line\r\nthird line",
  });

  assertEquals(
    stdout[0],
    "WARN stage=rewrite record=2 kind=lua.custom_warning",
  );
  assertEquals(stdout[1], "  first line\nsecond line\nthird line");
});

Deno.test("CliReporter warning output clears an active progress line first", () => {
  const { reporter, stdout, rawStdout } = makeReporter({
    consoleMode: "warnings",
    progressEnabled: true,
    showThoughts: false,
  });

  reporter.onProgress({
    stageIdentifier: "rewrite",
    stageIndex: 0,
    mode: "record_transform",
    current: 1,
    total: 3,
    warningsSoFar: 0,
  });
  reporter.onWarning({
    stageIdentifier: "rewrite",
    stageIndex: 0,
    recordIndex: 4,
    kind: "validator_mismatch",
    message: "Rewrite drifted from the original turn",
  });

  assertEquals(rawStdout.length, 2);
  assertStringIncludes(rawStdout[0], "\r[rewrite] 1/3");
  assertEquals(rawStdout[1].startsWith("\r"), true);
  assertEquals(rawStdout[1].endsWith("\r"), true);
  assertEquals(rawStdout[1].includes("\n"), false);
  assertEquals(
    stdout[0],
    "WARN stage=rewrite record=4 kind=validator_mismatch",
  );
  assertEquals(stdout[1], "  Rewrite drifted from the original turn");
});

Deno.test("CliReporter full mode only emits full report output", () => {
  const { reporter, stdout, rawStdout } = makeReporter({
    consoleMode: "full",
    progressEnabled: false,
    showThoughts: false,
  });

  reporter.startRun({
    pipelineName: "demo",
    pipelinePath: "demo.pipeline.yaml",
    model: "mock-model",
    outputJsonlPath: "./tests/outputs/demo.jsonl",
    stageCount: 1,
    firstStageMode: "batch",
  });
  reporter.finishSuccess({
    outputJsonlPath: "./tests/outputs/demo.jsonl",
    reportPath: "./tests/outputs/demo.report.json",
    warningsCount: 0,
    durationMs: 10,
  });
  reporter.printFullReport('{"ok":true}');

  assertEquals(stdout, []);
  assertEquals(rawStdout, ['{"ok":true}\n']);
});

Deno.test("CliReporter progress rendering updates a single line", () => {
  const { reporter, rawStdout } = makeReporter({
    consoleMode: "summary",
    progressEnabled: true,
    showThoughts: false,
  });

  reporter.onProgress({
    stageIdentifier: "rewrite",
    stageIndex: 0,
    mode: "record_transform",
    current: 1,
    total: 3,
    warningsSoFar: 0,
  });
  reporter.onProgress({
    stageIdentifier: "rewrite",
    stageIndex: 0,
    mode: "record_transform",
    current: 3,
    total: 3,
    warningsSoFar: 1,
  });

  assertEquals(rawStdout.length, 2);
  assertStringIncludes(rawStdout[0], "\r[rewrite] 1/3");
  assertStringIncludes(rawStdout[1], "\r[rewrite] 3/3");
  assertStringIncludes(rawStdout[1], "complete");
});

Deno.test("CliReporter unknown-total progress does not render as complete", () => {
  const { reporter, rawStdout } = makeReporter({
    consoleMode: "summary",
    progressEnabled: true,
    showThoughts: false,
  });

  reporter.onProgress({
    stageIdentifier: "stream-rewrite",
    stageIndex: 0,
    mode: "record_transform",
    current: 1,
    warningsSoFar: 6,
  });

  assertEquals(rawStdout.length, 1);
  assertStringIncludes(rawStdout[0], "\r[stream-rewrite] 1");
  assertStringIncludes(rawStdout[0], "warnings=6");
  const markerIndex = rawStdout[0].indexOf("⟾➤");
  assertEquals(markerIndex >= 0, true);
  assertEquals(markerIndex < rawStdout[0].length - 12, true);
});

Deno.test("CliReporter renders a startup heartbeat before first progress", () => {
  const { reporter, rawStdout, tickStartupPulse } = makeReporter({
    consoleMode: "warnings",
    progressEnabled: true,
    showThoughts: false,
  });

  reporter.startRun({
    pipelineName: "demo",
    pipelinePath: "demo.pipeline.yaml",
    model: "mock-model",
    outputJsonlPath: "./tests/outputs/demo.jsonl",
    stageCount: 1,
    firstStageMode: "record_transform",
  });
  tickStartupPulse();
  tickStartupPulse();

  assertEquals(rawStdout.length, 3);
  assertStringIncludes(rawStdout[0], "\rstarting.");
  assertStringIncludes(rawStdout[1], "\rstarting..");
  assertStringIncludes(rawStdout[2], "\rstarting...");
});

Deno.test("CliReporter clears startup heartbeat when real progress arrives", () => {
  const { reporter, rawStdout } = makeReporter({
    consoleMode: "warnings",
    progressEnabled: true,
    showThoughts: false,
  });

  reporter.startRun({
    pipelineName: "demo",
    pipelinePath: "demo.pipeline.yaml",
    model: "mock-model",
    outputJsonlPath: "./tests/outputs/demo.jsonl",
    stageCount: 1,
    firstStageMode: "record_transform",
  });
  reporter.onProgress({
    stageIdentifier: "rewrite",
    stageIndex: 0,
    mode: "record_transform",
    current: 1,
    total: 3,
    warningsSoFar: 0,
  });

  assertEquals(rawStdout.length, 2);
  assertStringIncludes(rawStdout[0], "\rstarting.");
  assertStringIncludes(rawStdout[1], "\r[rewrite] 1/3");
});

Deno.test("CliReporter dispose cancels active startup pulse interval", () => {
  const cleared: unknown[] = [];
  const reporter = new CliReporter({
    consoleMode: "summary",
    progressEnabled: true,
    showThoughts: false,
  }, {
    writeStdoutLine: () => {},
    writeStderrLine: () => {},
    writeStdoutRaw: () => {},
    writeStderrRaw: () => {},
    now: () => 0,
    setInterval: () => 99,
    clearInterval: (id) => {
      cleared.push(id);
    },
  });

  reporter.startRun({
    pipelineName: "demo",
    pipelinePath: "demo.pipeline.yaml",
    model: "mock-model",
    outputJsonlPath: "./tests/outputs/demo.jsonl",
    stageCount: 1,
  });
  reporter.dispose();

  assertEquals(cleared, [99]);
});

Deno.test("CliReporter onThoughts routes to stderr in full mode and is suppressed in quiet mode", () => {
  const full = makeReporter({
    consoleMode: "full",
    progressEnabled: false,
    showThoughts: true,
  });
  full.reporter.onThoughts("internal thought");
  assertEquals(full.stdout, []);
  assertEquals(full.stderr, ["Model thoughts:", "internal thought"]);

  const quiet = makeReporter({
    consoleMode: "quiet",
    progressEnabled: false,
    showThoughts: true,
  });
  quiet.reporter.onThoughts("internal thought");
  assertEquals(quiet.stdout, []);
  assertEquals(quiet.stderr, []);
});

Deno.test("CliReporter throttles unknown-total progress within 100ms window", () => {
  let currentNow = 0;
  const rawStdout: string[] = [];
  const reporter = new CliReporter({
    consoleMode: "summary",
    progressEnabled: true,
    showThoughts: false,
  }, {
    writeStdoutLine: () => {},
    writeStderrLine: () => {},
    writeStdoutRaw: (text) => rawStdout.push(text),
    writeStderrRaw: () => {},
    now: () => currentNow,
    setInterval: () => 1,
    clearInterval: () => {},
  });

  reporter.onProgress({
    stageIdentifier: "stream",
    stageIndex: 0,
    mode: "record_transform",
    current: 1,
    warningsSoFar: 0,
  });
  currentNow = 50;
  reporter.onProgress({
    stageIdentifier: "stream",
    stageIndex: 0,
    mode: "record_transform",
    current: 2,
    warningsSoFar: 0,
  });
  currentNow = 120;
  reporter.onProgress({
    stageIdentifier: "stream",
    stageIndex: 0,
    mode: "record_transform",
    current: 3,
    warningsSoFar: 0,
  });

  assertEquals(rawStdout.length, 2);
  assertStringIncludes(rawStdout[0], "\r[stream] 1");
  assertStringIncludes(rawStdout[1], "\r[stream] 3");
});
