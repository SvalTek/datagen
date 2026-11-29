import type { ModelMessage } from "ai";
import type {
  LlmExecutor,
  LlmRunResult,
  LlmStructuredRequest,
  LlmTextRequest,
} from "./types.ts";

/** @internal Vibes transcript-bearing result consumed only by Agent modules. */
export interface LlmAgentExecutionResult<T> extends LlmRunResult<T> {
  messages: ModelMessage[];
}

/** @internal Executor capability required by Datagen's Agent implementations. */
export interface LlmAgentExecutor extends LlmExecutor {
  runTextForAgent(
    request: LlmTextRequest,
  ): Promise<LlmAgentExecutionResult<string>>;
  runStructuredForAgent<T>(
    request: LlmStructuredRequest<T>,
  ): Promise<LlmAgentExecutionResult<T>>;
  streamTextForAgent(
    request: LlmTextRequest,
    onToken: (token: string) => void,
  ): Promise<LlmAgentExecutionResult<string>>;
}
