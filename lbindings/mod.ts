import type { LuaBindingFactory } from "LuaBridge";
import type {
  ExecuteLuaStageInput,
  LuaDiagnostics,
  StageBindingContext,
} from "./types.ts";
import { DiagnosticsBindings } from "./diagnostics.ts";
import { StageBindings } from "./stage.ts";
import { CheckBindings } from "./check.ts";
import { ObjectBindings } from "./object.ts";
import { ListBindings } from "./list.ts";
import { JsonBindings } from "./json.ts";
import { TextBindings } from "./text.ts";
import { RegexBindings } from "./regex.ts";
import { PromptBindings } from "./prompt.ts";
import { LlmBindings } from "./llm.ts";

export function createBindings(
  host: StageBindingContext,
  diagnostics: LuaDiagnostics,
  llmRequest?: ExecuteLuaStageInput["llmRequest"],
  abortSignal?: AbortSignal,
): LuaBindingFactory[] {
  return [
    (ctx) => new DiagnosticsBindings(ctx, diagnostics),
    (ctx) => new StageBindings(ctx, host),
    (ctx) => new CheckBindings(ctx),
    (ctx) => new ObjectBindings(ctx),
    (ctx) => new ListBindings(ctx),
    (ctx) => new JsonBindings(ctx),
    (ctx) => new TextBindings(ctx),
    (ctx) => new RegexBindings(ctx),
    (ctx) => new PromptBindings(ctx),
    (ctx) => new LlmBindings(ctx, llmRequest, abortSignal),
  ];
}
