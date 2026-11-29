import type { ModelMessage } from "ai";
import type {
  CompletionSettings,
  LlmCallCoordinates,
  LlmModelConfig,
} from "../types.ts";
import type { LlmAgentExecutor } from "../internal_types.ts";
import { type AgentRunResult, toAgentRunResult } from "./agent_result.ts";

export const TEXT_GENERATION_SYSTEM = [
  "You execute one generation request for a Datagen workflow.",
  "The request is provided in tagged blocks in the following user message:",
  "<context>, <examples>, <rules>, <instructions>, <previous_attempt>, and <input>.",
  "<input> is the current turn for this call. Follow the <instructions> block; it",
  "defines the task and the required output.",
].join("\n");

export const TEXT_GENERATION_INSTRUCTIONS =
  "Return only the result that <instructions> asks for, with no extra commentary.";

export interface TextGenerationInput {
  prompt: string;
  systemPrompt?: string;
  instructions?: string;
  messageHistory?: ModelMessage[];
  historyTokenBudget?: number;
  settings?: CompletionSettings;
  coordinates?: LlmCallCoordinates;
  abortSignal?: AbortSignal;
  timeoutMs?: number;
}

export class TextGenerationAgent {
  constructor(
    private readonly executor: LlmAgentExecutor,
    private readonly model: LlmModelConfig,
  ) {}

  async run(input: TextGenerationInput): Promise<AgentRunResult<string>> {
    return toAgentRunResult(
      await this.executor.runTextForAgent({
        agent: "text-generation",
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

  async stream(
    input: TextGenerationInput,
    onToken: (token: string) => void,
  ): Promise<AgentRunResult<string>> {
    return toAgentRunResult(
      await this.executor.streamTextForAgent({
        agent: "text-generation",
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
      }, onToken),
    );
  }
}
