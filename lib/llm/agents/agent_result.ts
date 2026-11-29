import type { LlmRunResult } from "../types.ts";
import type { LlmAgentExecutionResult } from "../internal_types.ts";
import type { GeneratedHistoryController } from "../generated_history.ts";

export interface AgentRunResult<T> extends LlmRunResult<T> {
  commitGeneratedHistory(
    controller: GeneratedHistoryController | undefined,
  ): void;
}

export function toAgentRunResult<T>(
  result: LlmAgentExecutionResult<T>,
): AgentRunResult<T> {
  return {
    output: result.output,
    metadata: result.metadata,
    commitGeneratedHistory(controller): void {
      controller?.commit(result.messages);
    },
  };
}
