import {
  Agent,
  MaxRetriesError,
  tokenTrimHistoryProcessor,
} from "@vibesjs/sdk";
import {
  type LanguageModel,
  type ModelMessage,
  NoObjectGeneratedError,
  wrapLanguageModel,
} from "ai";
import { z } from "zod";
import {
  createLanguageModel,
  normalizeOllamaEndpoint,
  normalizeOpenAiEndpoint,
  toVibesModelSettings,
} from "./model_factory.ts";
import type {
  LlmExecutionHooks,
  LlmExecutor,
  LlmRequestBase,
  LlmRunMetadata,
  LlmRunResult,
  LlmStructuredRequest,
  LlmTextRequest,
  LlmUsage,
} from "./types.ts";
import { LlmStructuredOutputError, LlmTruncatedOutputError } from "./types.ts";
import type {
  LlmAgentExecutionResult,
  LlmAgentExecutor,
} from "./internal_types.ts";

// Datagen owns CLI/report output; AI SDK warnings must not corrupt JSON stdout.
globalThis.AI_SDK_LOG_WARNINGS = false;

// AI SDK 6 warns directly through console.warn when ModelMessage history
// contains system-role messages. Vibes 1.0.13 intentionally accepts that
// history but does not expose AI SDK's allowSystemInMessages option. The
// default already permits the messages, so suppress only this exact warning
// until Vibes can forward the explicit opt-in.
const SYSTEM_MESSAGES_WARNING =
  "AI SDK Warning: System messages in the prompt or messages fields can be a security risk because they may enable prompt injection attacks. Use the system option instead when possible. Set allowSystemInMessages to true to suppress this warning, or false to throw an error.";
const originalConsoleWarn = console.warn.bind(console);
console.warn = (...data: unknown[]): void => {
  if (data.length === 1 && data[0] === SYSTEM_MESSAGES_WARNING) return;
  originalConsoleWarn(...data);
};

function normalizeUsage(usage: {
  inputTokens: number;
  outputTokens: number;
  totalTokens: number;
  requests: number;
}): LlmUsage {
  return {
    inputTokens: usage.inputTokens,
    outputTokens: usage.outputTokens,
    totalTokens: usage.totalTokens,
    requests: usage.requests,
  };
}

function jsonSafeToolMetadata(
  metadata: Map<string, Record<string, unknown>>,
  hooks: LlmExecutionHooks,
): Record<string, Record<string, unknown>> {
  const output: Record<string, Record<string, unknown>> = {};
  for (const [key, value] of metadata) {
    try {
      output[key] = JSON.parse(JSON.stringify(value)) as Record<
        string,
        unknown
      >;
    } catch {
      hooks.onMetadataWarning?.(
        `Omitted non-serializable tool metadata for call '${key}'`,
      );
    }
  }
  return output;
}

function extractReasoning(messages: ModelMessage[]): string {
  const chunks: string[] = [];
  for (const message of messages) {
    if (message.role !== "assistant" || !Array.isArray(message.content)) {
      continue;
    }
    for (const part of message.content) {
      if (!part || typeof part !== "object") continue;
      const record = part as Record<string, unknown>;
      if (
        (record.type === "reasoning" || record.type === "reasoning-delta") &&
        typeof record.text === "string"
      ) {
        chunks.push(record.text);
      }
    }
  }
  return chunks.join("\n").trim();
}

function baseMetadata(
  request: LlmRequestBase,
  streamed: boolean,
): Omit<LlmRunMetadata, "usage" | "toolMetadata"> {
  return {
    callId: crypto.randomUUID(),
    agent: request.agent,
    provider: request.model.provider,
    endpoint: request.model.provider === "ollama"
      ? normalizeOllamaEndpoint(request.model.endpoint)
      : normalizeOpenAiEndpoint(request.model.endpoint),
    model: request.model.model,
    streamed,
    ...request.coordinates,
  };
}

function historyProcessors(request: LlmRequestBase) {
  return request.historyTokenBudget !== undefined
    ? [tokenTrimHistoryProcessor(request.historyTokenBudget)]
    : [];
}

// Vibes' run results omit termination information. Observe it at the model
// boundary, before structured parsing can disguise truncation as a schema error.
function observeTermination(
  model: LanguageModel,
  request: LlmRequestBase,
  streamed: boolean,
) {
  if (typeof model === "string" || model.specificationVersion !== "v3") {
    throw new Error("Datagen requires an AI SDK v3 language model instance");
  }
  const metadata: LlmRunMetadata = {
    ...baseMetadata(request, streamed),
    usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0, requests: 0 },
  };
  let text = "";
  let streamFailure: unknown;
  const finish = (reason: { unified: string; raw?: string }, usage: {
    inputTokens: { total?: number };
    outputTokens: { total?: number };
  }) => {
    metadata.finishReason = reason.unified;
    metadata.rawFinishReason = reason.raw;
    const inputTokens = usage.inputTokens.total ?? 0;
    const outputTokens = usage.outputTokens.total ?? 0;
    metadata.usage = {
      inputTokens,
      outputTokens,
      totalTokens: inputTokens + outputTokens,
      requests: metadata.usage.requests + 1,
    };
    if (reason.unified === "length") {
      throw new LlmTruncatedOutputError(text, {
        ...metadata,
        usage: {
          inputTokens,
          outputTokens,
          totalTokens: inputTokens + outputTokens,
          requests: 1,
        },
      });
    }
  };
  return {
    metadata,
    get streamFailure() {
      return streamFailure;
    },
    model: wrapLanguageModel({
      model,
      middleware: {
        specificationVersion: "v3",
        async wrapGenerate({ doGenerate }) {
          const result = await doGenerate();
          text = result.content.filter((part) => part.type === "text").map(
            (part) => part.text,
          ).join("");
          finish(result.finishReason, result.usage);
          return result;
        },
        async wrapStream({ doStream }) {
          const result = await Promise.resolve(doStream()).catch((error) => {
            streamFailure = error;
            throw error;
          });
          return {
            ...result,
            stream: result.stream.pipeThrough(
              new TransformStream({
                transform(chunk, controller) {
                  if (chunk.type === "error") streamFailure = chunk.error;
                  if (chunk.type === "text-delta") text += chunk.delta;
                  if (chunk.type === "finish") {
                    finish(chunk.finishReason, chunk.usage);
                  }
                  controller.enqueue(chunk);
                },
              }),
            ),
          };
        },
      },
    }),
  };
}

export class VibesLlmExecutor implements LlmExecutor, LlmAgentExecutor {
  constructor(
    private readonly hooks: LlmExecutionHooks = {},
    private readonly modelFactory: (
      config: LlmTextRequest["model"],
      settings: LlmTextRequest["settings"],
    ) => LanguageModel | undefined = () => undefined,
  ) {}

  async runText(
    request: LlmTextRequest,
  ): Promise<LlmRunResult<string>> {
    const { output, metadata } = await this.runTextForAgent(request);
    return { output, metadata };
  }

  async runTextForAgent(
    request: LlmTextRequest,
  ): Promise<LlmAgentExecutionResult<string>> {
    const injectedModel = this.modelFactory(request.model, request.settings);
    const observed = observeTermination(
      injectedModel ??
        createLanguageModel(request.model, request.settings),
      request,
      false,
    );
    const model = observed.model;
    const agent = new Agent({
      name: request.agent,
      model,
      ...(request.systemPrompt ? { systemPrompt: request.systemPrompt } : {}),
      ...(request.instructions ? { instructions: request.instructions } : {}),
      historyProcessors: historyProcessors(request),
      modelSettings: toVibesModelSettings(request.settings),
      maxRetries: 0,
    });
    const runner = injectedModel ? agent.override({ model }) : agent;
    const result = await runner.run(request.prompt, {
      ...(request.messageHistory
        ? { messageHistory: request.messageHistory }
        : {}),
    });
    const thoughts = extractReasoning(result.newMessages);
    if (thoughts) this.hooks.onThoughts?.(thoughts);
    return {
      output: result.output,
      messages: result.messages,
      metadata: {
        ...observed.metadata,
        vibesRunId: result.runId,
        usage: normalizeUsage(result.usage),
        validationRetryCount: result.retryCount,
        toolMetadata: jsonSafeToolMetadata(result.toolMetadata, this.hooks),
      },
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
    const isObjectSchema = request.schema instanceof z.ZodObject;
    let observed: ReturnType<typeof observeTermination> | undefined;
    try {
      const injectedModel = this.modelFactory(request.model, request.settings);
      observed = observeTermination(
        injectedModel ?? createLanguageModel(
          request.model,
          request.settings,
        ),
        request,
        false,
      );
      const model = observed.model;
      const agentOptions = {
        name: request.agent,
        model,
        ...(request.systemPrompt ? { systemPrompt: request.systemPrompt } : {}),
        ...(request.instructions ? { instructions: request.instructions } : {}),
        historyProcessors: historyProcessors(request),
        modelSettings: toVibesModelSettings(request.settings),
        outputMode: request.outputMode ?? "native",
        maxRetries: 0,
      } as const;
      const runOptions = request.messageHistory
        ? { messageHistory: request.messageHistory }
        : {};
      const objectAgent = new Agent({
        ...agentOptions,
        outputSchema: request.schema,
      });
      const envelopedAgent = new Agent({
        ...agentOptions,
        outputSchema: z.object({ value: request.schema }),
      });
      const result = isObjectSchema
        ? await (injectedModel ? objectAgent.override({ model }) : objectAgent)
          .run(request.prompt, runOptions)
        : await (injectedModel
          ? envelopedAgent.override({ model })
          : envelopedAgent).run(request.prompt, runOptions);
      const thoughts = extractReasoning(result.newMessages);
      if (thoughts) this.hooks.onThoughts?.(thoughts);
      const output = isObjectSchema
        ? result.output as T
        : (result.output as { value: T }).value;
      return {
        output,
        messages: result.messages,
        metadata: {
          ...observed.metadata,
          vibesRunId: result.runId,
          usage: normalizeUsage(result.usage),
          validationRetryCount: result.retryCount,
          toolMetadata: jsonSafeToolMetadata(result.toolMetadata, this.hooks),
        },
      };
    } catch (error) {
      // Native output is parsed by AI SDK before Vibes' own validators run.
      // Transport, authorization, and provider failures must retain their
      // original identity so Datagen can classify them as model-call errors.
      if (
        !(error instanceof MaxRetriesError) &&
        !NoObjectGeneratedError.isInstance(error)
      ) throw error;
      const rawOutput = NoObjectGeneratedError.isInstance(error)
        ? error.text
        : error && typeof error === "object" &&
            "rawOutput" in error &&
            typeof (error as { rawOutput?: unknown }).rawOutput === "string"
        ? (error as { rawOutput: string }).rawOutput
        : undefined;
      throw new LlmStructuredOutputError(
        error instanceof Error ? error.message : "Structured model run failed",
        {
          cause: error,
          rawOutput,
          metadata: {
            ...(observed?.metadata ?? {
              ...baseMetadata(request, false),
              usage: {
                inputTokens: 0,
                outputTokens: 0,
                totalTokens: 0,
                requests: 1,
              },
            }),
            validationRetryCount: 0,
            toolMetadata: {},
          },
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
    const injectedModel = this.modelFactory(request.model, request.settings);
    const observed = observeTermination(
      injectedModel ?? createLanguageModel(
        request.model,
        request.settings,
      ),
      request,
      true,
    );
    const model = observed.model;
    const agent = new Agent({
      name: request.agent,
      model,
      ...(request.systemPrompt ? { systemPrompt: request.systemPrompt } : {}),
      ...(request.instructions ? { instructions: request.instructions } : {}),
      historyProcessors: historyProcessors(request),
      modelSettings: toVibesModelSettings(request.settings),
      maxRetries: 0,
    });
    const runner = injectedModel ? agent.override({ model }) : agent;
    const stream = runner.stream(request.prompt, {
      ...(request.messageHistory
        ? { messageHistory: request.messageHistory }
        : {}),
    });
    let completed;
    try {
      for await (const chunk of stream.textStream) onToken(chunk);
      completed = await Promise.all([
        stream.output,
        stream.messages,
        stream.newMessages,
        stream.usage,
      ]);
    } catch (error) {
      // The SDK may replace a provider error with NoOutputGeneratedError.
      // Preserve the original identity/message for the same failure policy
      // used by non-streamed calls (especially authorization failures).
      throw observed.streamFailure ?? error;
    }
    const [output, messages, newMessages, usage] = completed;
    const thoughts = extractReasoning(newMessages);
    if (thoughts) this.hooks.onThoughts?.(thoughts);
    return {
      output,
      messages,
      // Vibes' StreamResult carries no run id, retry count, or tool metadata,
      // and the event stream exposes none of them either. These are omitted
      // rather than synthesized so the metadata never claims a value the SDK
      // did not report. Datagen owns retries, so validationRetryCount would
      // be 0 regardless.
      metadata: {
        ...observed.metadata,
        usage: normalizeUsage(usage),
      },
    };
  }
}
