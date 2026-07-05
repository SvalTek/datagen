/**
 * Copyright (C) 2026 Theros <https://github.com/therosin>
 *
 * This file is part of Datagen.
 *
 * Datagen is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * Datagen is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with Datagen.  If not, see <https://www.gnu.org/licenses/>.
 */

/**
 * Chat template engine for formatting LLM messages using Nunjucks/Jinja2-style
 * templates. Supports built-in named templates (chatml, llama3, mistral),
 * inline template code, and file-based template loading.
 *
 * In text-completion mode, the rendered template output is sent as a single
 * prompt string instead of an array of chat messages.
 */

// Nunjucks types (minimal — we import the runtime dynamically)
import type { ConfigureOptions } from "nunjucks";
import type { ChatTemplateSource } from "../structures/TaskSchema.ts";
import { isAbsolute, relative, resolve } from "@std/path";

// ============================================================================
// Types
// ============================================================================

export interface ChatMessage {
  role: "system" | "user" | "assistant";
  content: string;
}

/** Workflow-level chat template configuration. */
export type ChatTemplateConfig = string | ChatTemplateSource;

/** Resolved, ready-to-use template definition. */
interface ResolvedTemplate {
  templateStr: string;
  label: string;
}

// ============================================================================
// Built-in named templates
// ============================================================================

const BUILTIN_TEMPLATES: Record<string, string> = {
  /**
   * ChatML format: <|im_start|>role\ncontent<|im_end|>
   * Used by: Qwen, Phi-3, many fine-tuned models
   */
  chatml: [
    "{% for message in messages %}",
    "{% if message.role == 'system' %}<|im_start|>system",
    "{{ message.content }}<|im_end|>",
    "{% elif message.role == 'user' %}<|im_start|>user",
    "{{ message.content }}<|im_end|>",
    "{% elif message.role == 'assistant' %}<|im_start|>assistant",
    "{{ message.content }}<|im_end|>",
    "{% endif %}",
    "{% endfor %}",
    "{% if add_generation_prompt %}<|im_start|>assistant{% endif %}",
  ].join("\n"),

  /**
   * Llama 3 format: <|begin_of_text|><|start_header_id|>role<|end_header_id|>\n\ncontent<|eot_id|>
   * Used by: Llama 3, Llama 3.1, Llama 3.2
   */
  llama3: [
    "{% if bos_token %}<|begin_of_text|>{% endif %}",
    "{% for message in messages %}",
    "{% if message.role == 'system' %}<|start_header_id|>system<|end_header_id|>",
    "{{ message.content | safe }}<|eot_id|>",
    "{% elif message.role == 'user' %}<|start_header_id|>user<|end_header_id|>",
    "{{ message.content | safe }}<|eot_id|>",
    "{% elif message.role == 'assistant' %}<|start_header_id|>assistant<|end_header_id|>",
    "{{ message.content | safe }}<|eot_id|>",
    "{% endif %}",
    "{% endfor %}",
    "{% if add_generation_prompt %}<|start_header_id|>assistant<|end_header_id|>{% endif %}",
  ].join("\n"),

  /**
   * Mistral format: [INST] instruction [/INST]
   * Used by: Mistral, Mixtral
   * Note: Mistral format alternates user/assistant with special tokens.
   * System messages are treated as user messages prefixed.
   */
  mistral: [
    "{% for message in messages %}",
    "{% if message.role == 'system' and loop.first %}{{ message.content }}\n\n",
    "{% elif message.role == 'user' %}[INST] {{ message.content }} [/INST]",
    "{% elif message.role == 'assistant' %}{{ message.content }}</s>",
    "{% endif %}",
    "{% endfor %}",
  ].join("\n"),

  /**
   * OpenAI-compatible default format: basic role-prefixed lines.
   * Used as fallback when no template is configured.
   */
  default: [
    "{% for message in messages %}",
    "{{ message.role | capitalize }}: {{ message.content }}",
    "{% endfor %}",
    "{% if add_generation_prompt %}Assistant:{% endif %}",
  ].join("\n"),
};

// ============================================================================
// Template resolution
// ============================================================================

function resolveTemplateSource(
  config: ChatTemplateConfig | undefined,
  workflowDir: string,
): ResolvedTemplate {
  if (!config) {
    return { templateStr: BUILTIN_TEMPLATES.default, label: "default" };
  }

  // Shorthand string — check if it's a built-in name or file: prefix or inline template
  if (typeof config === "string") {
    if (config in BUILTIN_TEMPLATES) {
      return { templateStr: BUILTIN_TEMPLATES[config], label: config };
    }
    // Check for file: prefix shorthand
    if (config.startsWith("file:")) {
      const rawPath = config.slice(5);
      const resolvedPath = resolveWorkflowLocalPath(workflowDir, rawPath);
      return { templateStr: `__file__:${resolvedPath}`, label: resolvedPath };
    }
    // Treat as raw inline template
    return { templateStr: config, label: "inline" };
  }

  // Object-based config
  if (config.source === "named") {
    const name = config.name;
    const builtin = BUILTIN_TEMPLATES[name];
    if (builtin) {
      return { templateStr: builtin, label: name };
    }
    throw new Error(
      `Unknown named chat template '${name}'. Available: ${
        Object.keys(BUILTIN_TEMPLATES).join(", ")
      }`,
    );
  }

  if (config.source === "inline") {
    return { templateStr: config.code, label: "inline" };
  }

  if (config.source === "file") {
    // Resolve relative to workflow directory
    const resolvedPath = resolveWorkflowLocalPath(workflowDir, config.filePath);
    if (resolvedPath) {
      // File will be read at render time; store path marker
      return { templateStr: `__file__:${resolvedPath}`, label: resolvedPath };
    }
    throw new Error(`Chat template file path is required`);
  }

  throw new Error(
    `Invalid chat template config: expected string or {source, code/filePath/name}`,
  );
}

function resolveWorkflowLocalPath(
  workflowDir: string,
  requestedPath: string,
): string {
  const resolvedWorkflowDir = resolve(workflowDir);
  const resolvedPath = resolve(resolvedWorkflowDir, requestedPath);
  const relativePath = relative(resolvedWorkflowDir, resolvedPath);
  if (relativePath.startsWith("..") || isAbsolute(relativePath)) {
    throw new Error(
      `Chat template file '${requestedPath}' must stay within workflow directory '${resolvedWorkflowDir}'`,
    );
  }
  return resolvedPath;
}

// ============================================================================
// Template rendering
// ============================================================================

let nunjucksEnvPromise: Promise<any> | null = null;

async function getNunjucksEnv(): Promise<any> {
  if (nunjucksEnvPromise) return nunjucksEnvPromise;

  // Lazy-import nunjucks (single async init; concurrent calls share the promise)
  nunjucksEnvPromise = (async () => {
    const nunjucks = await import("nunjucks");

    const env = new nunjucks.Environment(
      undefined,
      {
        autoescape: false,
        trimBlocks: true,
        lstripBlocks: true,
        throwOnUndefined: false,
      } satisfies ConfigureOptions,
    );

    // Add a `capitalize` filter (Jinja2 built-in, missing from Nunjucks default)
    env.addFilter("capitalize", (str: unknown) => {
      if (typeof str !== "string") return "";
      return str.charAt(0).toUpperCase() + str.slice(1).toLowerCase();
    });

    return env;
  })();

  return nunjucksEnvPromise;
}

async function readTemplateFile(templateStr: string): Promise<string> {
  // Check for file marker
  if (templateStr.startsWith("__file__:")) {
    const filePath = templateStr.slice("__file__:".length);
    const content = await Deno.readTextFile(filePath);
    return content;
  }
  return templateStr;
}

export interface RenderChatTemplateOptions {
  /** The messages to render */
  messages: ChatMessage[];
  /** Add generation prompt suffix (e.g. "assistant:") */
  addGenerationPrompt?: boolean;
  /** Add BOS token (for llama3 etc.) */
  bosToken?: boolean;
  /** Current workflow directory for relative file resolution */
  workflowDir?: string;
}

/**
 * Render a chat template with the given messages.
 *
 * @param config Template config (string name, inline code, file path, or object)
 * @param options Render options
 * @returns The rendered template string
 */
export async function renderChatTemplate(
  config: ChatTemplateConfig | undefined,
  options: RenderChatTemplateOptions,
): Promise<string> {
  const workflowDir = options.workflowDir ?? ".";
  const resolved = resolveTemplateSource(config, workflowDir);
  const templateStr = await readTemplateFile(resolved.templateStr);

  const env = await getNunjucksEnv();

  // Compile and render
  const renderResult = env.renderString(templateStr, {
    messages: options.messages,
    add_generation_prompt: options.addGenerationPrompt ?? true,
    bos_token: options.bosToken ?? false,
  });

  return renderResult.trim();
}

// ============================================================================
// Stage prompt field template rendering
// ============================================================================

/**
 * Context available when rendering stage field templates.
 */
export interface StageTemplateContext {
  initialContext?: unknown;
  currentIterItem?: unknown;
  priorStageOutputs?: Array<{ stageIdentifier: string; output: unknown }>;
  pipelineInputRecords?: unknown[];
  stage?: { identifier: string; index: number };
}

/**
 * Render a stage field that may contain Nunjucks template expressions.
 *
 * Template variables available:
 *   - `initialContext` — the pipeline's initial context
 *   - `outputsByStage` — object keyed by stage identifier → stage output
 *   - `currentIterItem` — the current iteration item (iter mode only)
 *   - `pipelineInputRecords` — pipeline input records array
 *   - `stage` — object with `identifier` (stage id/name) and `index` (stage index)
 *
 * Missing variables render as empty string (graceful degradation).
 * Plain strings without template syntax pass through unchanged.
 */
export async function renderStageField(
  fieldValue: string,
  context: StageTemplateContext,
): Promise<string> {
  const env = await getNunjucksEnv();

  const outputsByStage: Record<string, unknown> = {};
  if (context.priorStageOutputs) {
    for (const s of context.priorStageOutputs) {
      outputsByStage[s.stageIdentifier] = s.output;
    }
  }

  const templateContext: Record<string, unknown> = {};
  if (context.initialContext !== undefined) {
    templateContext.initialContext = context.initialContext;
  }
  if (Object.keys(outputsByStage).length > 0) {
    templateContext.outputsByStage = outputsByStage;
  }
  if (context.currentIterItem !== undefined) {
    templateContext.currentIterItem = context.currentIterItem;
  }
  if (context.pipelineInputRecords !== undefined) {
    templateContext.pipelineInputRecords = context.pipelineInputRecords;
  }
  if (context.stage !== undefined) {
    templateContext.stage = context.stage;
  }

  return env.renderString(fieldValue, templateContext);
}

// ============================================================================
// Utility: build a ChatMessage array from the ChatSession-style history
// ============================================================================

export function buildChatMessages(
  history: Array<{ role: "system" | "user" | "assistant"; content: string }>,
  systemMessage: string,
  userContent: string,
): ChatMessage[] {
  const messages: ChatMessage[] = [];
  if (systemMessage.trim()) {
    messages.push({ role: "system", content: systemMessage });
  }
  messages.push(...history);
  messages.push({ role: "user", content: userContent });
  return messages;
}
