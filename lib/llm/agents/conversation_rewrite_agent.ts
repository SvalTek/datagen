import type { ModelMessage } from "ai";
import type {
  CompletionSettings,
  LlmCallCoordinates,
  LlmModelConfig,
} from "../types.ts";
import type { LlmAgentExecutor } from "../internal_types.ts";
import { type AgentRunResult, toAgentRunResult } from "./agent_result.ts";

export const CONVERSATION_REWRITE_SYSTEM = [
  "You rewrite one target turn in a Datagen conversation record.",
  "The request is provided in tagged blocks in the following user message:",
  "<context>, <examples>, <rules>, <instructions>, <previous_attempt>, and <target_turn>.",
  "Earlier source conversation turns are supplied as real chat messages before that",
  "message; <target_turn> is the turn you must rewrite.",
  "Follow the <instructions> block; it defines the task and the required output.",
].join("\n");

export const CONVERSATION_REWRITE_INSTRUCTIONS = [
  "Return only the complete rewritten target-turn text, and nothing outside <target_turn>",
  "unless <instructions> says otherwise.",
].join("\n");

export interface ConversationRewriteInput {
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

export class ConversationRewriteAgent {
  constructor(
    private readonly executor: LlmAgentExecutor,
    private readonly model: LlmModelConfig,
  ) {}

  async run(
    input: ConversationRewriteInput,
  ): Promise<AgentRunResult<string>> {
    return toAgentRunResult(
      await this.executor.runTextForAgent({
        agent: "conversation-rewrite",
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
    input: ConversationRewriteInput,
    onToken: (token: string) => void,
  ): Promise<AgentRunResult<string>> {
    return toAgentRunResult(
      await this.executor.streamTextForAgent({
        agent: "conversation-rewrite",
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
