import LuaBridge from "LuaBridge";
import { dirname, isAbsolute, join, relative } from "@std/path";
import type { StageInput } from "../structures/TaskSchema.ts";
import { createBindings } from "../lbindings/mod.ts";
import {
  type ExecuteLuaStageInput,
  type ExecuteLuaStageResult,
  LuaDiagnostics,
} from "../lbindings/types.ts";
import {
  toErrorMessage,
  validateSerializable,
} from "../lbindings/internal/values.ts";
import { toAbortError } from "./RunUtils.ts";
export type {
  ExecuteLuaStageInput,
  ExecuteLuaStageResult,
  LuaLlmRequestResult,
  LuaStageDebugEntry,
  LuaStageExecutionContext,
  LuaStageInfo,
  LuaStageMetric,
  LuaStageNote,
  LuaStageWarning,
} from "../lbindings/types.ts";

const LUA_RUNTIME_DEFAULTS = {
  functionTimeoutMs: 1000,
  injectObjects: true,
  enableProxy: true,
  traceAllocations: false,
} as const;

const LUA_HARDEN_SANDBOX_SCRIPT = `
debug = nil
io = nil
dofile = nil
loadfile = nil
if type(package) == "table" then
  package.loadlib = nil
end
if type(os) == "table" then
  os.execute = nil
  os.exit = nil
end
`;

async function resolveWorkflowLocalFile(
  workflowPath: string,
  requestedPath: string,
): Promise<string> {
  const baseDir = dirname(workflowPath);
  const resolvedBaseDir = await Deno.realPath(baseDir);
  const joinedPath = isAbsolute(requestedPath)
    ? requestedPath
    : join(baseDir, requestedPath);
  const resolvedPath = await Deno.realPath(joinedPath);
  const relativePath = relative(resolvedBaseDir, resolvedPath);
  if (
    relativePath === ".." ||
    relativePath.startsWith("../") ||
    relativePath.startsWith("..\\") ||
    isAbsolute(relativePath)
  ) {
    throw new Error(
      `Lua script file '${requestedPath}' must stay within workflow directory '${resolvedBaseDir}'`,
    );
  }
  return resolvedPath;
}

async function resolveLuaScript(
  stage: StageInput,
  workflowPath: string,
): Promise<{ scriptText: string; resolvedFilePath?: string }> {
  if (!stage.lua) {
    throw new Error("lua stages require a lua block");
  }

  if (stage.lua.source === "inline") {
    return { scriptText: stage.lua.code ?? "" };
  }

  const filePath = stage.lua.filePath ?? "";
  const resolvedFilePath = await resolveWorkflowLocalFile(
    workflowPath,
    filePath,
  );
  const scriptText = await Deno.readTextFile(resolvedFilePath);
  return { scriptText, resolvedFilePath };
}

export async function executeLuaStage(
  input: ExecuteLuaStageInput,
): Promise<ExecuteLuaStageResult> {
  const diagnostics = new LuaDiagnostics();
  const { warnings, infos, metrics, notes, debugEntries } = diagnostics;

  let scriptText = "";
  let resolvedFilePath: string | undefined;
  try {
    const resolved = await resolveLuaScript(input.stage, input.workflowPath);
    scriptText = resolved.scriptText;
    resolvedFilePath = resolved.resolvedFilePath;
  } catch (error) {
    return {
      ok: false,
      errorKind: "lua_script_load_failed",
      message: `Failed to load lua script: ${toErrorMessage(error)}`,
      cause: error,
      warnings,
      infos,
      metrics,
      notes,
      debugEntries,
    };
  }

  if (input.abortSignal?.aborted) {
    return {
      ok: false,
      errorKind: "lua_execution_failed",
      message: "Lua stage execution aborted",
      cause: toAbortError(input.abortSignal),
      warnings,
      infos,
      metrics,
      notes,
      debugEntries,
      scriptText,
      resolvedFilePath,
    };
  }

  const runtime = {
    ...LUA_RUNTIME_DEFAULTS,
    ...(input.pipelineRuntime ?? {}),
    ...(input.stage.lua?.runtime ?? {}),
  };

  // Isolate host state from in-place Lua table/proxy mutations.
  const isolatedContext = structuredClone(input.context);

  let bridge: LuaBridge | undefined;
  try {
    bridge = new LuaBridge({}, {
      functionTimeout: runtime.functionTimeoutMs,
      openStandardLibs: true,
      injectObjects: runtime.injectObjects,
      enableProxy: runtime.enableProxy,
      traceAllocations: runtime.traceAllocations,
      bindings: createBindings(
        {
          context: isolatedContext,
          stageIdentifier: input.stageIdentifier,
          stageIndex: input.stageIndex,
          workflowPath: input.workflowPath,
          runtime,
          resolvedFilePath,
        },
        diagnostics,
        input.llmRequest,
        input.abortSignal,
      ),
    });
    await bridge.init();
    await bridge.execute(LUA_HARDEN_SANDBOX_SCRIPT);
    const output = await bridge.execute(scriptText, isolatedContext);

    const serializableIssue = validateSerializable(output);
    if (serializableIssue) {
      return {
        ok: false,
        errorKind: "lua_invalid_output",
        message:
          `Lua stage output must be JSON-serializable: ${serializableIssue}`,
        warnings,
        infos,
        metrics,
        notes,
        debugEntries,
        scriptText,
        resolvedFilePath,
      };
    }

    try {
      JSON.stringify(output);
    } catch (error) {
      return {
        ok: false,
        errorKind: "lua_invalid_output",
        message: `Lua stage output must be JSON-serializable: ${
          toErrorMessage(error)
        }`,
        cause: error,
        warnings,
        infos,
        metrics,
        notes,
        debugEntries,
        scriptText,
        resolvedFilePath,
      };
    }

    return {
      ok: true,
      output,
      warnings,
      infos,
      metrics,
      notes,
      debugEntries,
      scriptText,
      resolvedFilePath,
    };
  } catch (error) {
    return {
      ok: false,
      errorKind: "lua_execution_failed",
      message: `Lua stage execution failed: ${toErrorMessage(error)}`,
      cause: error,
      warnings,
      infos,
      metrics,
      notes,
      debugEntries,
      scriptText,
      resolvedFilePath,
    };
  } finally {
    try {
      bridge?.close();
    } catch {
      // Ignore bridge teardown errors so execution results are preserved.
    }
  }
}
