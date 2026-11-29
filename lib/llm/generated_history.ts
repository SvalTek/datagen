import type { ModelMessage } from "ai";
import type { CompletionSettings } from "./types.ts";
import { applyPriorTurns } from "./context_compiler.ts";

const DEFAULT_HISTORY_TOKEN_BUDGET = 4096;
const MAX_STORED_HISTORY_MESSAGES = 200;

export function resolveHistoryTokenBudget(
  configured: number | undefined,
  settings: CompletionSettings | undefined,
): number {
  if (configured !== undefined) return configured;
  if (settings?.num_ctx !== undefined && settings.num_ctx > 0) {
    return Math.max(1, Math.floor(settings.num_ctx / 2));
  }
  return DEFAULT_HISTORY_TOKEN_BUDGET;
}

function estimateMessageTokens(message: ModelMessage): number {
  const contentText = typeof message.content === "string"
    ? message.content
    : JSON.stringify(message.content ?? "");
  // Approximate 4 characters per token plus per-message framing overhead.
  return Math.max(1, Math.ceil(contentText.length / 4)) + 4;
}

/**
 * Trim historical messages to fit within `maxTokens` while ALWAYS preserving:
 * - all system messages, and
 * - the final user message (the current turn's prompt).
 *
 * Drops oldest historical messages in user/assistant pairs when possible so
 * strict chat templates never receive an orphaned leading assistant turn.
 */
export function trimHistoryPreservingCurrentTurn(
  maxTokens: number,
): (messages: ModelMessage[]) => ModelMessage[] {
  return (messages: ModelMessage[]): ModelMessage[] => {
    if (messages.length === 0) return messages;
    const totalTokens = messages.reduce(
      (sum, msg) => sum + estimateMessageTokens(msg),
      0,
    );
    if (totalTokens <= maxTokens) return messages;

    const systemMessages = messages.filter((msg) => msg.role === "system");
    const nonSystemMessages = messages.filter((msg) => msg.role !== "system");
    if (nonSystemMessages.length <= 1) return messages;

    const currentTurn = nonSystemMessages[nonSystemMessages.length - 1];
    const history = nonSystemMessages.slice(0, -1);

    const fixedTokens = systemMessages.reduce(
      (sum, msg) => sum + estimateMessageTokens(msg),
      0,
    ) + estimateMessageTokens(currentTurn);
    const remainingBudget = Math.max(0, maxTokens - fixedTokens);

    const keptHistory: ModelMessage[] = [];
    let usedHistoryTokens = 0;

    for (let i = history.length - 1; i >= 0; i--) {
      const msg = history[i];
      const cost = estimateMessageTokens(msg);
      if (usedHistoryTokens + cost > remainingBudget) break;
      keptHistory.unshift(msg);
      usedHistoryTokens += cost;
    }

    // Avoid leaving an orphaned assistant turn at the start of trimmed history.
    while (keptHistory.length > 0 && keptHistory[0].role === "assistant") {
      keptHistory.shift();
    }

    return [...systemMessages, ...keptHistory, currentTurn];
  };
}

export class GeneratedHistoryController {
  private messages: ModelMessage[] | undefined;

  constructor(
    private readonly maxStoredMessages = MAX_STORED_HISTORY_MESSAGES,
  ) {}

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
    const cloned = structuredClone(messages);
    if (cloned.length > this.maxStoredMessages) {
      const system = cloned.filter((m) => m.role === "system");
      const nonSystem = cloned.filter((m) => m.role !== "system");
      const tailLimit = Math.max(0, this.maxStoredMessages - system.length);
      const tail = tailLimit === 0 ? [] : nonSystem.slice(-tailLimit);
      while (tail.length > 0 && tail[0].role === "assistant") {
        tail.shift();
      }
      this.messages = [...system, ...tail];
      return;
    }
    this.messages = cloned;
  }
}
