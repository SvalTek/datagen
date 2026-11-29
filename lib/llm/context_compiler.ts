import type { ModelMessage } from "ai";
import type { StageInput } from "../../structures/TaskSchema.ts";
import {
  renderNunjucksTemplate,
  renderStageField,
  type StageTemplateContext,
} from "../StageTemplate.ts";

const DEFAULT_SYSTEM_TEMPLATE = `{% if stageSystem %}
{{ agentSystem }}

{{ stageSystem }}
{% else %}
{{ agentSystem }}
{% endif %}`;

// The agent's standing contract lives here: Vibes resolves it every turn
// without spending context history. Nothing else goes in this channel - the
// task, its rules and its demonstrations are read once, next to the work item.
const DEFAULT_INSTRUCTIONS_TEMPLATE = "{{ agentInstructions }}";

// Everything the pipeline author wrote, ordered by how much it matters to the
// call: context first, then the demonstrations of the task, then the task
// itself sitting directly against the turn to act on.
const DEFAULT_USER_TEMPLATE = `{% if stageContext %}
<context>
{{ stageContext }}
</context>

{% endif %}
{% if examplesText %}
<examples>
{{ examplesText }}
</examples>

{% endif %}
{% if rulesText %}
<rules>
{{ rulesText }}
</rules>

{% endif %}
{% if stageInstructions %}
<instructions>
{{ stageInstructions }}
</instructions>

{% endif %}
{% if hint %}
<previous_attempt>
{{ hint }}
</previous_attempt>

{% endif %}
{{ inputBlock }}`;

function wrapInput(inputText: string): string {
  return `<input>\n${inputText}\n</input>`;
}

function wrapTargetTurn(inputText: string): string {
  return `<target_turn>\n${inputText}\n</target_turn>`;
}

export interface CompileLlmContextInput {
  stage: StageInput;
  agentSystem: string;
  agentInstructions?: string;
  input?: unknown;
  inputText: string;
  hint?: string;
  sourceHistory?: ModelMessage[];
  templateContext: StageTemplateContext;
  currentTurn?: unknown;
  /** Render the final input as a <target_turn> block (conversation rewrite). */
  targetTurn?: boolean;
  /** Distinguishes repeated calls (per turn/item) when rotating examples. */
  exampleOffset?: number;
  /**
   * Overrides `stage.priorTurns`. `conversation_rewrite` passes the window
   * already resolved from `transform.priorTurns`.
   */
  priorTurns?: number;
}

export interface CompiledLlmContext {
  systemPrompt?: string;
  instructions?: string;
  messageHistory?: ModelMessage[];
  prompt: string;
}

/**
 * Bound the resolved message history to the N most recent turns.
 *
 * This operates on the history that is actually about to be sent, whatever
 * produced it: source dataset turns for `conversation_rewrite`, authored
 * `stage.history` for other modes, or the seed a generated-history controller
 * supplies. Keeping the tail is what preserves continuity; a stage with no
 * history source is unaffected.
 */
export function applyPriorTurns(
  messages: ModelMessage[],
  limit: number | undefined,
): ModelMessage[] {
  // `slice(-0)` is `slice(0)`, and negative limits would slice from the front.
  if (limit === undefined) return messages;
  if (limit <= 0) return [];
  return messages.slice(-limit);
}

async function renderSyntheticHistory(
  stage: StageInput,
  context: StageTemplateContext,
): Promise<ModelMessage[]> {
  return await Promise.all((stage.history ?? []).map(async (turn) => ({
    role: turn.role,
    content: await renderStageField(turn.content, context),
  })));
}

function formatExampleValue(value: string | string[]): string {
  const raw = typeof value === "string"
    ? value
    : JSON.stringify(value, null, 2);
  // YAML block scalars keep the source indentation, which would otherwise make
  // every demonstration look misindented to the model.
  return dedent(raw);
}

function dedent(text: string): string {
  const normalized = text.replace(/\r\n/g, "\n");
  const lines = normalized.split("\n");
  const indents = lines
    .filter((line) => line.trim().length > 0)
    .map((line) => line.length - line.trimStart().length);
  const pad = indents.length > 0 ? Math.min(...indents) : 0;
  return pad === 0
    ? normalized
    : lines.map((line) => line.slice(pad)).join("\n");
}

/**
 * Pick which examples a single call shows.
 *
 * With `randomExamples`, the pool is shuffled once and then dealt in slices so
 * consecutive calls see different demonstrations and every example gets used,
 * rather than drawing at random and sometimes repeating the same two. The
 * offset keeps a retry on the same item showing the same slice, so a retry
 * still tests the same thing.
 */
function selectExamples(
  examples: NonNullable<StageInput["examples"]>,
  stage: StageInput,
  callOffset: number,
): NonNullable<StageInput["examples"]> {
  if (examples.length === 0) return [];
  const count = Math.min(
    stage.exampleCount ?? examples.length,
    examples.length,
  );
  if (count <= 0) return [];
  if (!stage.randomExamples) {
    return examples.slice(0, count);
  }
  const pool = shuffle(examples, stage.exampleSeed);
  const start = ((callOffset * count) % pool.length + pool.length) %
    pool.length;
  return Array.from(
    { length: count },
    (_, i) => pool[(start + i) % pool.length],
  );
}

/** Resolve one shuffle seed for a stage execution, shared by items and retries. */
export function prepareStageExamples(stage: StageInput): StageInput {
  return stage.randomExamples && stage.exampleSeed === undefined
    ? { ...stage, exampleSeed: Math.floor(Math.random() * 2 ** 31) }
    : stage;
}

function shuffle<T>(items: T[], seed: number | undefined): T[] {
  const out = [...items];
  let state = (seed ?? Math.floor(Math.random() * 2 ** 31)) & 0x7fffffff;
  for (let i = out.length - 1; i > 0; i--) {
    state = (Math.imul(state, 1103515245) + 12345) & 0x7fffffff;
    const j = (state >>> 16) % (i + 1);
    [out[i], out[j]] = [out[j], out[i]];
  }
  return out;
}

export function formatTaskExamples(
  examples: NonNullable<StageInput["examples"]>,
): string {
  return examples.map((example, index) =>
    [
      `<example id="ex-${index + 1}">`,
      `<input>\n${formatExampleValue(example.input)}\n</input>`,
      `<output>\n${formatExampleValue(example.output)}\n</output>`,
      `</example>`,
    ].join("\n")
  ).join("\n");
}

function toBulletList(values: string[]): string {
  return values.map((value) => `- ${value}`).join("\n");
}

async function renderRules(
  stage: StageInput,
  context: StageTemplateContext,
): Promise<{
  include: string[];
  exclude: string[];
  text: string;
}> {
  const include = (await Promise.all(
    (stage.rules?.include ?? []).map((rule) => renderStageField(rule, context)),
  )).map((rule) => rule.trim()).filter((rule) => rule.length > 0);
  const exclude = (await Promise.all(
    (stage.rules?.exclude ?? []).map((rule) => renderStageField(rule, context)),
  )).map((rule) => rule.trim()).filter((rule) => rule.length > 0);
  const sections: string[] = [];
  if (include.length > 0) {
    sections.push(`Rules (include):\n${toBulletList(include)}`);
  }
  if (exclude.length > 0) {
    sections.push(`Rules (exclude):\n${toBulletList(exclude)}`);
  }
  return { include, exclude, text: sections.join("\n\n") };
}

function trimOptional(value: string): string | undefined {
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

export async function compileLlmContext(
  input: CompileLlmContextInput,
): Promise<CompiledLlmContext> {
  const stageSystem = input.stage.system?.trim()
    ? (await renderStageField(input.stage.system.trim(), input.templateContext))
      .trim()
    : "";
  const stageInstructions = (await renderStageField(
    input.stage.instructions.trim(),
    input.templateContext,
  )).trim();
  const stageContext = input.stage.context?.trim()
    ? (await renderStageField(
      input.stage.context.trim(),
      input.templateContext,
    )).trim()
    : "";
  const examples = selectExamples(
    input.stage.examples ?? [],
    input.stage,
    input.exampleOffset ?? 0,
  );
  const examplesText = examples.length > 0 ? formatTaskExamples(examples) : "";
  const renderedRules = await renderRules(input.stage, input.templateContext);
  const priorStageOutputs = input.templateContext.priorStageOutputs ?? [];
  const syntheticHistory = await renderSyntheticHistory(
    input.stage,
    input.templateContext,
  );
  const outputsByStage = Object.fromEntries(
    priorStageOutputs.map((prior) => [prior.stageIdentifier, prior.output]),
  );

  const templateValues: Record<string, unknown> = {
    agentSystem: input.agentSystem,
    agentInstructions: input.agentInstructions ?? "",
    stageSystem,
    stageInstructions,
    examples,
    examplesText,
    stageContext,
    rules: {
      include: renderedRules.include,
      exclude: renderedRules.exclude,
    },
    rulesText: renderedRules.text,
    hint: input.hint?.trim() ?? "",
    input: input.input,
    inputText: input.inputText,
    currentTurn: input.currentTurn,
    currentIterItem: input.templateContext.currentIterItem,
    initialContext: input.templateContext.initialContext,
    priorStageOutputs,
    outputsByStage,
    pipelineInputRecords: input.templateContext.pipelineInputRecords,
    llmRunsByStage: input.templateContext.llmRunsByStage,
    stage: input.templateContext.stage,
  };

  const systemPrompt = await renderNunjucksTemplate(
    input.stage.promptTemplates?.system ?? DEFAULT_SYSTEM_TEMPLATE,
    templateValues,
  );
  const instructions = await renderNunjucksTemplate(
    input.stage.promptTemplates?.instructions ?? DEFAULT_INSTRUCTIONS_TEMPLATE,
    templateValues,
  );
  const inputBlock = input.inputText.trim().length === 0
    ? ""
    : input.targetTurn
    ? wrapTargetTurn(input.inputText)
    : wrapInput(input.inputText);
  const prompt = (await renderNunjucksTemplate(
    input.stage.promptTemplates?.user ?? DEFAULT_USER_TEMPLATE,
    { ...templateValues, inputBlock },
  )).trim();

  if (!prompt) {
    throw new Error("Rendered final user prompt must not be empty");
  }

  const resolvedHistory = syntheticHistory.length ||
      input.sourceHistory?.length
    ? [
      ...syntheticHistory,
      ...structuredClone(input.sourceHistory ?? []),
    ]
    : undefined;

  return {
    systemPrompt: trimOptional(systemPrompt),
    instructions: trimOptional(instructions),
    messageHistory: resolvedHistory === undefined ? undefined : applyPriorTurns(
      resolvedHistory,
      input.priorTurns ?? input.stage.priorTurns,
    ),
    prompt,
  };
}
