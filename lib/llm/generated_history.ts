import type { ModelMessage } from "ai";
import type { CompletionSettings } from "./types.ts";
import { applyPriorTurns } from "./context_compiler.ts";

const DEFAULT_HISTORY_TOKEN_BUDGET = 4096;

export function resolveHistoryTokenBudget(
  configured: number | undefined,
  settings: CompletionSettings | undefined,
): number {
  if (configured !== undefined) return configured;
  if (settings?.num_ctx !== undefined) {
    return Math.max(1, Math.floor(settings.num_ctx / 2));
  }
  return DEFAULT_HISTORY_TOKEN_BUDGET;
}

export class GeneratedHistoryController {
  private messages: ModelMessage[] | undefined;

  current(
    seed?: ModelMessage[],
    priorTurns?: number,
  ): ModelMessage[] | undefined {
    const current = this.messages ?? seed;
    return current?.length
      ? applyPriorTurns(structuredClone(current), priorTurns)
      : undefined;
  }

  commit(messages: ModelMessage[]): void {
    this.messages = structuredClone(messages);
  }
}
