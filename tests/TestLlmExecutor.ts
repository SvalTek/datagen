import type { ModelMessage } from "ai";
import type {
  CompletionSettings,
  LlmRunMetadata,
  LlmRunResult,
  LlmStructuredRequest,
  LlmTextRequest,
} from "../lib/llm/types.ts";
import { LlmStructuredOutputError } from "../lib/llm/types.ts";
import type {
  LlmAgentExecutionResult,
  LlmAgentExecutor,
} from "../lib/llm/internal_types.ts";

export interface ChatTransportPayload {
  model: string;
  messages: Array<{ role: string; content: string }>;
  stream?: boolean;
  [key: string]: unknown;
}

export interface ChatTransport {
  endpoint: string;
  request(payload: ChatTransportPayload): Promise<unknown>;
}

function textContent(message: ModelMessage): string {
  return typeof message.content === "string"
    ? message.content
    : JSON.stringify(message.content);
}

function extractOutput(response: unknown): string {
  const value = response as {
    choices?: Array<{ message?: { content?: string }; text?: string }>;
  };
  return value.choices?.[0]?.message?.content ?? value.choices?.[0]?.text ?? "";
}

function metadata(request: LlmTextRequest, streamed = false): LlmRunMetadata {
  return {
    callId: crypto.randomUUID(),
    agent: request.agent,
    provider: request.model.provider,
    endpoint: request.model.endpoint,
    model: request.model.model,
    streamed,
    usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0, requests: 1 },
    ...(streamed ? {} : { toolMetadata: {} }),
    ...request.coordinates,
  };
}

/** Offline-only model executor used by workflow tests. */
export class TestLlmExecutor implements LlmAgentExecutor {
  constructor(
    private readonly model = "mock-model",
    private readonly defaults: CompletionSettings = {},
    private readonly transport: ChatTransport,
  ) {}

  fork(): TestLlmExecutor {
    return new TestLlmExecutor(this.model, this.defaults, this.transport);
  }

  async runText(
    request: LlmTextRequest,
  ): Promise<LlmRunResult<string>> {
    const { output, metadata } = await this.runTextForAgent(request);
    return { output, metadata };
  }

  async runTextForAgent(
    request: LlmTextRequest,
  ): Promise<LlmAgentExecutionResult<string>> {
    const historyMessages: ModelMessage[] = structuredClone(
      request.messageHistory ?? [],
    );
    const messages: ModelMessage[] = structuredClone(historyMessages);
    if (request.systemPrompt || request.instructions) {
      messages.unshift({
        role: "system",
        content: [request.systemPrompt, request.instructions].filter(Boolean)
          .join("\n\n"),
      });
    }
    messages.push({
      role: "user",
      content: request.prompt,
    });
    const response = await this.transport.request({
      model: request.model.model,
      messages: messages.map((message) => ({
        role: message.role,
        content: textContent(message),
      })),
      ...this.defaults,
      ...request.settings,
    });
    const output = extractOutput(response);
    historyMessages.push(
      { role: "user", content: request.prompt },
      { role: "assistant", content: output },
    );
    return {
      output,
      messages: historyMessages,
      metadata: metadata(request),
    };
  }

  async runStructured<T>(
    request: LlmStructuredRequest<T>,
  ): Promise<LlmRunResult<T>> {
    const { output, metadata } = await this.runStructuredForAgent(request);
    return { output, metadata };
  }

  async runStructuredForAgent<T>(
    request: LlmStructuredRequest<T>,
  ): Promise<LlmAgentExecutionResult<T>> {
    const result = await this.runTextForAgent(request);
    try {
      return {
        output: request.schema.parse(JSON.parse(result.output)),
        messages: result.messages,
        metadata: result.metadata,
      };
    } catch (error) {
      throw new LlmStructuredOutputError(
        "Structured output validation failed",
        {
          cause: error,
          rawOutput: result.output,
          metadata: result.metadata,
        },
      );
    }
  }

  async streamText(
    request: LlmTextRequest,
    onToken: (token: string) => void,
  ): Promise<LlmRunResult<string>> {
    const { output, metadata } = await this.streamTextForAgent(
      request,
      onToken,
    );
    return { output, metadata };
  }

  async streamTextForAgent(
    request: LlmTextRequest,
    onToken: (token: string) => void,
  ): Promise<LlmAgentExecutionResult<string>> {
    const result = await this.runTextForAgent(request);
    onToken(result.output);
    const { toolMetadata: _toolMetadata, ...restMetadata } = result.metadata;
    return { ...result, metadata: { ...restMetadata, streamed: true } };
  }
}
