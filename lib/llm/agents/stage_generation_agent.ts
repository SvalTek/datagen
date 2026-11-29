import type { ModelMessage } from "ai";
import type { ZodType } from "zod";
import type { OutputMode } from "@vibesjs/sdk";
import type {
  CompletionSettings,
  LlmCallCoordinates,
  LlmModelConfig,
} from "../types.ts";
import type { LlmAgentExecutor } from "../internal_types.ts";
import { type AgentRunResult, toAgentRunResult } from "./agent_result.ts";

export const STAGE_GENERATION_SYSTEM = [
  "You execute one stage of a Datagen dataset-generation workflow.",
  "The request is provided in tagged blocks in the following user message:",
  "<context>, <examples>, <rules>, <instructions>, <previous_attempt>, and <input>.",
  "<input> is the current turn for this call. Follow the <instructions> block; it",
  "defines the task and the required output.",
].join("\n");

export const STAGE_GENERATION_INSTRUCTIONS = [
  "Work only on the current request.",
  "Return only the result that <instructions> asks for, with no extra commentary.",
].join("\n");

export interface StageGenerationInput<T = string> {
  prompt: string;
  systemPrompt?: string;
  instructions?: string;
  messageHistory?: ModelMessage[];
  historyTokenBudget?: number;
  schema?: ZodType<T>;
  outputMode?: OutputMode;
  settings?: CompletionSettings;
  coordinates?: LlmCallCoordinates;
  abortSignal?: AbortSignal;
  timeoutMs?: number;
}

export class StageGenerationAgent {
  constructor(
    private readonly executor: LlmAgentExecutor,
    private readonly model: LlmModelConfig,
  ) {}

  run(
    input: Omit<StageGenerationInput<string>, "schema" | "outputMode">,
  ): Promise<AgentRunResult<string>>;
  run<T>(
    input: StageGenerationInput<T> & { schema: ZodType<T> },
  ): Promise<AgentRunResult<T>>;
  run<T>(
    input: StageGenerationInput<T>,
  ): Promise<AgentRunResult<T | string>>;
  async run<T>(
    input: StageGenerationInput<T>,
  ): Promise<AgentRunResult<T | string>> {
    if (input.schema) {
      return toAgentRunResult(
        await this.executor.runStructuredForAgent({
          agent: "stage-generation",
          model: this.model,
          prompt: input.prompt,
          systemPrompt: input.systemPrompt,
          instructions: input.instructions,
          messageHistory: input.messageHistory,
          historyTokenBudget: input.historyTokenBudget,
          schema: input.schema,
          outputMode: input.outputMode,
          settings: input.settings,
          coordinates: input.coordinates,
          abortSignal: input.abortSignal,
          timeoutMs: input.timeoutMs,
        }),
      );
    }
    return toAgentRunResult(
      await this.executor.runTextForAgent({
        agent: "stage-generation",
        model: this.model,
        prompt: input.prompt,
        systemPrompt: input.systemPrompt,
        instructions: input.instructions,
        messageHistory: input.messageHistory,
        historyTokenBudget: input.historyTokenBudget,
        settings: input.settings,
        coordinates: input.coordinates,
        abortSignal: input.abortSignal,
        timeoutMs: input.timeoutMs,
      }),
    );
  }
}
