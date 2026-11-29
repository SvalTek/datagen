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
import { z } from "zod";

export type PipelineReasoningMode = "off" | "think" | "openai";
export type PipelineProvider = "openai" | "ollama";
export type StructuredOutputMode = "native" | "tool" | "prompted";

export const TurnExampleSchema = z.object({
  input: z.union([z.string(), z.array(z.string())]),
  output: z.union([z.string(), z.array(z.string())]),
}).strict();

export const StageRulesSchema = z.object({
  include: z.array(z.string()).optional(),
  exclude: z.array(z.string()).optional(),
}).strict().optional();

export const StageInputSourceSchema = z.object({
  source: z.enum(["pipeline_input", "previous_stage"]).optional(),
}).strict().optional();

const StageWhenSchema = z.object({
  path: z.string().min(1),
  equals: z.unknown().optional(),
  notEquals: z.unknown().optional(),
  any: z.array(z.unknown()).min(1).optional(),
  notAny: z.array(z.unknown()).min(1).optional(),
  strict: z.boolean().optional(),
}).strict().superRefine((value, ctx) => {
  const operatorCount = Number(value.equals !== undefined) +
    Number(value.notEquals !== undefined) +
    Number(value.any !== undefined) +
    Number(value.notAny !== undefined);
  if (operatorCount !== 1) {
    ctx.addIssue({
      code: "custom",
      message:
        "stage.when requires exactly one of equals, notEquals, any, or notAny",
    });
  }
});

const TurnWhenSchema = z.object({
  path: z.string().min(1),
  equals: z.unknown().optional(),
  notEquals: z.unknown().optional(),
  any: z.array(z.unknown()).min(1).optional(),
  notAny: z.array(z.unknown()).min(1).optional(),
}).strict().superRefine((value, ctx) => {
  const operatorCount = Number(value.equals !== undefined) +
    Number(value.notEquals !== undefined) +
    Number(value.any !== undefined) +
    Number(value.notAny !== undefined);
  if (operatorCount !== 1) {
    ctx.addIssue({
      code: "custom",
      message:
        "turnWhen requires exactly one of equals, notEquals, any, or notAny",
    });
  }
});

export const LuaRuntimeOptionsSchema = z.object({
  functionTimeoutMs: z.number().int().nonnegative().optional(),
  injectObjects: z.boolean().optional(),
  enableProxy: z.boolean().optional(),
  traceAllocations: z.boolean().optional(),
}).strict();

function createLuaBlockSchema(blockName: string) {
  return z.object({
    source: z.enum(["inline", "file"]),
    code: z.string().min(1).optional(),
    filePath: z.string().min(1).optional(),
    runtime: LuaRuntimeOptionsSchema.optional(),
  }).strict().superRefine((value, ctx) => {
    if (value.source === "inline") {
      if (!value.code?.trim()) {
        ctx.addIssue({
          code: "custom",
          message:
            `${blockName}.code is required when ${blockName}.source is inline`,
          path: ["code"],
        });
      }
      if (value.filePath !== undefined) {
        ctx.addIssue({
          code: "custom",
          message:
            `${blockName}.filePath is not allowed when ${blockName}.source is inline`,
          path: ["filePath"],
        });
      }
    }

    if (value.source === "file") {
      if (!value.filePath?.trim()) {
        ctx.addIssue({
          code: "custom",
          message:
            `${blockName}.filePath is required when ${blockName}.source is file`,
          path: ["filePath"],
        });
      }
      if (value.code !== undefined) {
        ctx.addIssue({
          code: "custom",
          message:
            `${blockName}.code is not allowed when ${blockName}.source is file`,
          path: ["code"],
        });
      }
    }
  });
}

const TurnPreprocessLuaSchema = createLuaBlockSchema("turnPreprocess");
const TurnPostprocessLuaSchema = createLuaBlockSchema("turnPostprocess");
export const LuaStageSchema = createLuaBlockSchema("lua");

export const ConversationRewriteTransformSchema = z.object({
  kind: z.literal("conversation_rewrite"),
  conversationsPath: z.string().min(1),
  roleField: z.string().min(1),
  contentField: z.string().min(1),
  targetRoles: z.array(z.string().min(1)).min(1),
  /** OPTIONAL: Keep only the N turns immediately before the target turn. */
  priorTurns: z.number().int().min(0).optional(),
  includeOriginalTargetTurn: z.boolean().optional(),
  turnPreprocess: TurnPreprocessLuaSchema.optional(),
  turnPostprocess: TurnPostprocessLuaSchema.optional(),
  turnWhen: TurnWhenSchema.optional(),
}).strict();

export const WorkflowDelegateSchema = z.object({
  workflowPath: z.string().min(1),
  inputFromPath: z.string().min(1),
  inputAs: z.enum(["initial_context", "pipeline_input"]).optional(),
  outputFrom: z.enum(["final_stage_output", "stage_key"]).optional(),
  outputStageKey: z.string().min(1).optional(),
  outputSelectPath: z.string().min(1).optional(),
  onFailure: z.enum(["fail", "warn"]).optional(),
  inheritParentCli: z.enum(["none", "completion", "all"]).optional(),
}).strict().superRefine((value, ctx) => {
  if (
    (value.outputFrom ?? "final_stage_output") === "stage_key" &&
    !value.outputStageKey?.trim()
  ) {
    ctx.addIssue({
      code: "custom",
      message:
        "delegate.outputStageKey is required when outputFrom is stage_key",
      path: ["outputStageKey"],
    });
  }
});

const PrefixedStringArrayRemapSchema = z.object({
  kind: z.literal("prefixed_string_array"),
  sourcePath: z.string().min(1),
  outputPath: z.string().min(1).optional(),
  roleField: z.string().min(1).optional(),
  contentField: z.string().min(1).optional(),
  prefixes: z.object({
    user: z.string().min(1),
    assistant: z.string().min(1),
    system: z.string().min(1).optional(),
  }).strict(),
  trimContent: z.boolean().optional(),
}).strict().superRefine((value, ctx) => {
  const roleField = value.roleField ?? "from";
  const contentField = value.contentField ?? "value";
  if (roleField === contentField) {
    ctx.addIssue({
      code: "custom",
      message: "remap roleField and contentField must be distinct",
      path: ["contentField"],
    });
  }
});

const AlpacaRemapSchema = z.object({
  kind: z.literal("alpaca"),
  instructionField: z.string().min(1).optional(),
  inputField: z.string().min(1).optional(),
  outputField: z.string().min(1).optional(),
  outputPath: z.string().min(1).optional(),
  roleField: z.string().min(1).optional(),
  contentField: z.string().min(1).optional(),
}).strict().superRefine((value, ctx) => {
  const roleField = value.roleField ?? "from";
  const contentField = value.contentField ?? "value";
  if (roleField === contentField) {
    ctx.addIssue({
      code: "custom",
      message: "remap roleField and contentField must be distinct",
      path: ["contentField"],
    });
  }
});

export const InputRemapSchema = z.discriminatedUnion("kind", [
  PrefixedStringArrayRemapSchema,
  AlpacaRemapSchema,
]);

export const ValidationWhenSchema = z.object({
  path: z.string().min(1).optional(),
  equals: z.union([z.string(), z.number(), z.boolean()]).optional(),
  notEquals: z.union([z.string(), z.number(), z.boolean()]).optional(),
}).strict().superRefine((value, ctx) => {
  const operatorCount = Number(value.equals !== undefined) +
    Number(value.notEquals !== undefined);
  if (operatorCount !== 1) {
    ctx.addIssue({
      code: "custom",
      message: "validate.when requires exactly one of equals or notEquals",
    });
  }
});

const ValidationRuleBaseShape = {
  name: z.string().min(1).optional(),
  path: z.string().min(1).optional(),
  hint: z.string().min(1).optional(),
  when: ValidationWhenSchema.optional(),
};

const ValidationScopedPatternSchema = z.object({
  pattern: z.string().min(1),
  flags: z.string().optional(),
}).strict();

const ValidationScopeSchema = z.object({
  includePattern: ValidationScopedPatternSchema.optional(),
  excludePatterns: z.array(ValidationScopedPatternSchema).min(1).optional(),
}).strict().superRefine((value, ctx) => {
  if (!value.includePattern && !value.excludePatterns?.length) {
    ctx.addIssue({
      code: "custom",
      message: "validate.scope requires includePattern and/or excludePatterns",
    });
  }
});

const ValidationSimilaritySchema = z.object({
  mode: z.enum(["fast", "detailed"]).optional(),
}).strict().optional();

const ValidationRuleContainsSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("contains"),
  value: z.string(),
});

const ValidationRuleNotContainsSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("not_contains"),
  value: z.string(),
});

const ValidationRuleRegexSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("regex"),
  pattern: z.string(),
  flags: z.string().optional(),
});

const ValidationRuleNotRegexSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("not_regex"),
  pattern: z.string(),
  flags: z.string().optional(),
});

const ValidationRuleMinLengthSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("min_length"),
  value: z.number().int().nonnegative(),
});

const ValidationRuleMaxLengthSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("max_length"),
  value: z.number().int().nonnegative(),
});

const ValidationRuleEqualsSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("equals"),
  value: z.union([z.string(), z.number(), z.boolean(), z.null()]),
});

const ValidationRuleNotEqualsSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("not_equals"),
  value: z.union([z.string(), z.number(), z.boolean(), z.null()]),
});

const ValidationRuleMustChangeFromPathSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("must_change_from_path"),
  otherPath: z.string().min(1),
  scope: ValidationScopeSchema.optional(),
});

const ValidationRuleMustChangeFromRefSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("must_change_from_ref"),
  ref: z.string().min(1),
  scope: ValidationScopeSchema.optional(),
});

const ValidationRuleNotEqualToPathSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("not_equal_to_path"),
  otherPath: z.string().min(1),
  scope: ValidationScopeSchema.optional(),
});

const ValidationRuleMaxSimilarityToPathSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("max_similarity_to_path"),
  otherPath: z.string().min(1),
  threshold: z.number().min(0).max(1),
  scope: ValidationScopeSchema.optional(),
  similarity: ValidationSimilaritySchema,
});

const ValidationRuleMinSimilarityToPathSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("min_similarity_to_path"),
  otherPath: z.string().min(1),
  threshold: z.number().min(0).max(1),
  scope: ValidationScopeSchema.optional(),
  similarity: ValidationSimilaritySchema,
});

const ValidationRuleNotEqualToRefSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("not_equal_to_ref"),
  ref: z.string().min(1),
  scope: ValidationScopeSchema.optional(),
});

const ValidationRuleMaxSimilarityToRefSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("max_similarity_to_ref"),
  ref: z.string().min(1),
  threshold: z.number().min(0).max(1),
  scope: ValidationScopeSchema.optional(),
  similarity: ValidationSimilaritySchema,
});

const ValidationRuleMinSimilarityToRefSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("min_similarity_to_ref"),
  ref: z.string().min(1),
  threshold: z.number().min(0).max(1),
  scope: ValidationScopeSchema.optional(),
  similarity: ValidationSimilaritySchema,
});

const ValidationRuleArrayMinLengthSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("array_min_length"),
  value: z.number().int().nonnegative(),
});

const ValidationRuleArrayMaxLengthSchema = z.strictObject({
  ...ValidationRuleBaseShape,
  kind: z.literal("array_max_length"),
  value: z.number().int().nonnegative(),
});

export const ValidationRuleSchema = z.discriminatedUnion("kind", [
  ValidationRuleContainsSchema,
  ValidationRuleNotContainsSchema,
  ValidationRuleRegexSchema,
  ValidationRuleNotRegexSchema,
  ValidationRuleMinLengthSchema,
  ValidationRuleMaxLengthSchema,
  ValidationRuleEqualsSchema,
  ValidationRuleNotEqualsSchema,
  ValidationRuleMustChangeFromPathSchema,
  ValidationRuleMustChangeFromRefSchema,
  ValidationRuleNotEqualToPathSchema,
  ValidationRuleMinSimilarityToPathSchema,
  ValidationRuleMaxSimilarityToPathSchema,
  ValidationRuleNotEqualToRefSchema,
  ValidationRuleMinSimilarityToRefSchema,
  ValidationRuleMaxSimilarityToRefSchema,
  ValidationRuleArrayMinLengthSchema,
  ValidationRuleArrayMaxLengthSchema,
]);

export const StageValidateSchema = z.object({
  onFailure: z.enum(["fail", "warn"]).optional(),
  rules: z.array(ValidationRuleSchema).min(1),
}).strict().optional();

export const StageRetrySchema = z.object({
  enabled: z.boolean().optional(),
  maxAttempts: z.number().int().min(1).optional(),
}).strict().optional();

export const StagePromptTemplatesSchema = z.object({
  system: z.string().min(1).optional(),
  instructions: z.string().min(1).optional(),
  user: z.string().min(1).optional(),
}).strict();

export const SyntheticHistoryTurnSchema = z.object({
  role: z.enum(["system", "user", "assistant"]),
  content: z.string().min(1),
}).strict();

const ConstrainPrimitiveValueSchema = z.union([
  z.string(),
  z.number(),
  z.boolean(),
  z.null(),
]);

export type ConstrainPrimitiveValue = z.infer<
  typeof ConstrainPrimitiveValueSchema
>;

export type ConstrainSchemaNode =
  | {
    type: "string";
    minLength?: number;
    maxLength?: number;
    pattern?: string;
    optional?: boolean;
    nullable?: boolean;
  }
  | {
    type: "number";
    min?: number;
    max?: number;
    int?: boolean;
    optional?: boolean;
    nullable?: boolean;
  }
  | {
    type: "boolean";
    optional?: boolean;
    nullable?: boolean;
  }
  | {
    type: "literal";
    value: ConstrainPrimitiveValue;
    optional?: boolean;
    nullable?: boolean;
  }
  | {
    type: "enum";
    values: ConstrainPrimitiveValue[];
    optional?: boolean;
    nullable?: boolean;
  }
  | {
    type: "array";
    items: ConstrainSchemaNode;
    minItems?: number;
    maxItems?: number;
    optional?: boolean;
    nullable?: boolean;
  }
  | {
    type: "object";
    shape: Record<string, ConstrainSchemaNode>;
    additionalProperties?: boolean;
    optional?: boolean;
    nullable?: boolean;
  };

const ConstrainNodeBaseShape = {
  optional: z.boolean().optional(),
  nullable: z.boolean().optional(),
};

export const ConstrainSchemaNodeSchema: z.ZodType<ConstrainSchemaNode> = z.lazy(
  () =>
    z.discriminatedUnion("type", [
      z.strictObject({
        ...ConstrainNodeBaseShape,
        type: z.literal("string"),
        minLength: z.number().int().nonnegative().optional(),
        maxLength: z.number().int().nonnegative().optional(),
        pattern: z.string().optional(),
      }).superRefine((value, ctx) => {
        if (
          value.minLength !== undefined &&
          value.maxLength !== undefined &&
          value.minLength > value.maxLength
        ) {
          ctx.addIssue({
            code: "custom",
            message: "constrain string minLength must be <= maxLength",
            path: ["maxLength"],
          });
        }
        if (value.pattern !== undefined) {
          try {
            new RegExp(value.pattern);
          } catch (error) {
            ctx.addIssue({
              code: "custom",
              message: `constrain string has invalid regex pattern: ${
                error instanceof Error ? error.message : String(error)
              }`,
              path: ["pattern"],
            });
          }
        }
      }),
      z.strictObject({
        ...ConstrainNodeBaseShape,
        type: z.literal("number"),
        min: z.number().optional(),
        max: z.number().optional(),
        int: z.boolean().optional(),
      }).superRefine((value, ctx) => {
        if (
          value.min !== undefined &&
          value.max !== undefined &&
          value.min > value.max
        ) {
          ctx.addIssue({
            code: "custom",
            message: "constrain number min must be <= max",
            path: ["max"],
          });
        }
      }),
      z.strictObject({
        ...ConstrainNodeBaseShape,
        type: z.literal("boolean"),
      }),
      z.strictObject({
        ...ConstrainNodeBaseShape,
        type: z.literal("literal"),
        value: ConstrainPrimitiveValueSchema,
      }),
      z.strictObject({
        ...ConstrainNodeBaseShape,
        type: z.literal("enum"),
        values: z.array(ConstrainPrimitiveValueSchema).min(1),
      }),
      z.strictObject({
        ...ConstrainNodeBaseShape,
        type: z.literal("array"),
        items: ConstrainSchemaNodeSchema,
        minItems: z.number().int().nonnegative().optional(),
        maxItems: z.number().int().nonnegative().optional(),
      }).superRefine((value, ctx) => {
        if (
          value.minItems !== undefined &&
          value.maxItems !== undefined &&
          value.minItems > value.maxItems
        ) {
          ctx.addIssue({
            code: "custom",
            message: "constrain array minItems must be <= maxItems",
            path: ["maxItems"],
          });
        }
      }),
      z.strictObject({
        ...ConstrainNodeBaseShape,
        type: z.literal("object"),
        shape: z.record(z.string().min(1), ConstrainSchemaNodeSchema),
        additionalProperties: z.boolean().optional(),
      }),
    ]),
);

export const StageSchema = z.object({
  name: z.string().min(1).optional(),
  id: z.string().min(1).optional(),
  description: z.string().optional(),
  model: z.string().min(1).optional(),
  instructions: z.string().min(1),
  system: z.string().optional(),
  rules: StageRulesSchema,
  context: z.string().optional(),
  history: z.array(SyntheticHistoryTurnSchema).min(1).optional(),
  examples: z.array(TurnExampleSchema).optional(),
  priorTurns: z.number().int().min(0).optional(),
  exampleCount: z.number().int().min(1).optional(),
  randomExamples: z.boolean().optional(),
  exampleSeed: z.number().optional(),
  promptTemplates: StagePromptTemplatesSchema.optional(),
  includeHistory: z.boolean().optional(),
  maxHistoryTokens: z.number().int().min(1).optional(),
  reasoning: z.boolean().optional(),
  mode: z.enum([
    "batch",
    "iter",
    "record_transform",
    "workflow_delegate",
    "lua",
  ]).optional(),
  dependsOn: z.array(z.string().min(1)).min(1).optional(),
  when: StageWhenSchema.optional(),
  parallelism: z.number().int().min(1).optional(),
  input: StageInputSourceSchema,
  transform: ConversationRewriteTransformSchema.optional(),
  delegate: WorkflowDelegateSchema.optional(),
  lua: LuaStageSchema.optional(),
  constrain: ConstrainSchemaNodeSchema.optional(),
  validate: StageValidateSchema,
  retry: StageRetrySchema,
}).strict().superRefine((value, ctx) => {
  const mode = value.mode ?? "batch";

  if (mode === "record_transform" && !value.transform) {
    ctx.addIssue({
      code: "custom",
      message: "record_transform stages require a transform block",
      path: ["transform"],
    });
  }

  if (mode !== "record_transform" && value.transform) {
    ctx.addIssue({
      code: "custom",
      message: "transform is only supported for record_transform stages",
      path: ["transform"],
    });
  }

  if (mode === "workflow_delegate" && !value.delegate) {
    ctx.addIssue({
      code: "custom",
      message: "workflow_delegate stages require a delegate block",
      path: ["delegate"],
    });
  }

  if (mode !== "workflow_delegate" && value.delegate) {
    ctx.addIssue({
      code: "custom",
      message: "delegate is only supported for workflow_delegate stages",
      path: ["delegate"],
    });
  }

  if (mode === "lua" && !value.lua) {
    ctx.addIssue({
      code: "custom",
      message: "lua stages require a lua block",
      path: ["lua"],
    });
  }

  if (mode !== "lua" && value.lua) {
    ctx.addIssue({
      code: "custom",
      message: "lua is only supported for lua stages",
      path: ["lua"],
    });
  }

  if (
    value.constrain &&
    (mode === "record_transform" || mode === "workflow_delegate")
  ) {
    ctx.addIssue({
      code: "custom",
      message: `constrain is not supported for ${mode} stages`,
      path: ["constrain"],
    });
  }

  if (value.validate && mode === "workflow_delegate") {
    ctx.addIssue({
      code: "custom",
      message: "validate is not supported for workflow_delegate stages",
      path: ["validate"],
    });
  }

  if (value.retry && (mode === "lua" || mode === "workflow_delegate")) {
    ctx.addIssue({
      code: "custom",
      message: `retry is not supported for ${mode} stages`,
      path: ["retry"],
    });
  }

  if (value.maxHistoryTokens !== undefined && !value.includeHistory) {
    ctx.addIssue({
      code: "custom",
      message: "maxHistoryTokens requires includeHistory: true",
      path: ["maxHistoryTokens"],
    });
  }

  if (
    value.includeHistory &&
    value.transform?.kind === "conversation_rewrite"
  ) {
    ctx.addIssue({
      code: "custom",
      message:
        "includeHistory is not supported for conversation_rewrite; source conversation turns already provide history",
      path: ["includeHistory"],
    });
  }

  if (
    value.includeHistory && (mode === "batch" || mode === "workflow_delegate")
  ) {
    ctx.addIssue({
      code: "custom",
      message: `includeHistory is not supported for ${mode} stages`,
      path: ["includeHistory"],
    });
  }

  if (
    value.history !== undefined &&
    value.transform?.kind === "conversation_rewrite"
  ) {
    ctx.addIssue({
      code: "custom",
      message:
        "history is not supported for conversation_rewrite; source conversation turns already provide history",
      path: ["history"],
    });
  }
});

export const PipelineInputSchema = z.object({
  path: z.string().min(1),
  format: z.enum(["json", "jsonl"]).optional(),
  readMode: z.enum(["eager", "stream"]).optional(),
  offset: z.number().int().nonnegative().optional(),
  limit: z.number().int().nonnegative().optional(),
  remap: InputRemapSchema.optional(),
}).strict().superRefine((value, ctx) => {
  if (value.readMode === "stream") {
    const inferredFormat = value.format ??
      (value.path.toLowerCase().endsWith(".json")
        ? "json"
        : value.path.toLowerCase().endsWith(".jsonl")
        ? "jsonl"
        : undefined);
    if (inferredFormat === "json") {
      ctx.addIssue({
        code: "custom",
        message: "readMode=stream is only supported for jsonl input",
        path: ["readMode"],
      });
    }
  }
});

export const PipelineDocumentSchema = z.object({
  version: z.union([z.string(), z.number()]).optional(),
  name: z.string().optional(),
  description: z.string().optional(),
  model: z.string().min(1).optional(),
  endpoint: z.string().min(1).optional(),
  provider: z.enum(["openai", "ollama"]).optional(),
  structuredOutputMode: z.enum(["native", "tool", "prompted"])
    .optional(),
  reasoningMode: z.enum(["off", "think", "openai"]).optional(),
  reasoningEffort: z.string().min(1).optional(),
  apiKeyEnv: z.string().min(1).optional(),
  httpReferer: z.string().min(1).optional(),
  xTitle: z.string().min(1).optional(),
  maxTokens: z.number().int().nonnegative().optional(),
  temperature: z.number().optional(),
  numCtx: z.number().int().positive().optional(),
  topP: z.number().optional(),
  topK: z.number().int().nonnegative().optional(),
  minP: z.number().optional(),
  input: PipelineInputSchema.optional(),
  outputDir: z.string().min(1).optional(),
  repeat: z.number().int().min(1).optional(),
  luaRuntime: LuaRuntimeOptionsSchema.optional(),
  stages: z.array(StageSchema).min(1),
}).strict().superRefine((value, ctx) => {
  if (value.name !== undefined) {
    const trimmed = value.name.trim();
    if (!trimmed) {
      ctx.addIssue({
        code: "custom",
        message: "Pipeline name must not be empty",
        path: ["name"],
      });
    } else if (/[\\/]/.test(trimmed)) {
      ctx.addIssue({
        code: "custom",
        message:
          "Pipeline name must not contain path separators because it is used for artifact filenames",
        path: ["name"],
      });
    }
  }

  const seen = new Set<string>();
  const seenIds = new Set<string>();
  const seenResolvedKeys = new Set<string>();
  const resolvedKeys = value.stages.map((stage, index) =>
    stage.id?.trim() || stage.name?.trim() || `stage-${index + 1}`
  );
  const resolvedKeySet = new Set(resolvedKeys);

  value.stages.forEach((stage, index) => {
    const resolvedKey = resolvedKeys[index];
    if (seenResolvedKeys.has(resolvedKey)) {
      ctx.addIssue({
        code: "custom",
        message: `Duplicate resolved stage key: ${resolvedKey}`,
        path: ["stages", index],
      });
    } else {
      seenResolvedKeys.add(resolvedKey);
    }

    if (stage.id) {
      if (seenIds.has(stage.id)) {
        ctx.addIssue({
          code: "custom",
          message: `Duplicate stage id: ${stage.id}`,
          path: ["stages", index, "id"],
        });
      } else {
        seenIds.add(stage.id);
      }
    }

    if (stage.name) {
      if (seen.has(stage.name)) {
        ctx.addIssue({
          code: "custom",
          message: `Duplicate stage name: ${stage.name}`,
          path: ["stages", index, "name"],
        });
      } else {
        seen.add(stage.name);
      }
    }
  });

  value.stages.forEach((stage, index) => {
    if (stage.dependsOn?.length) {
      for (const dep of stage.dependsOn) {
        const trimmedDep = dep.trim();
        if (!resolvedKeySet.has(trimmedDep)) {
          ctx.addIssue({
            code: "custom",
            message: `Unknown stage dependency '${dep}'`,
            path: ["stages", index, "dependsOn"],
          });
        }
      }
    }

    const mode = stage.mode ?? "batch";
    const hasDependencies = (stage.dependsOn?.length ?? 0) > 0 || index > 0;

    if (
      mode === "batch" && stage.input?.source === "pipeline_input" &&
      !value.input
    ) {
      ctx.addIssue({
        code: "custom",
        message:
          "batch stages using pipeline_input require pipeline.input to be configured",
        path: ["stages", index, "input", "source"],
      });
    }

    if (mode === "record_transform") {
      const source = stage.input?.source ??
        (index === 0 ? "pipeline_input" : "previous_stage");

      if (source === "pipeline_input" && !value.input) {
        ctx.addIssue({
          code: "custom",
          message:
            "record_transform stages using pipeline_input require pipeline.input to be configured",
          path: ["stages", index, "input", "source"],
        });
      }
    }

    if (mode === "lua") {
      const source = stage.input?.source ??
        (hasDependencies
          ? "previous_stage"
          : value.input
          ? "pipeline_input"
          : undefined);

      if (source === "pipeline_input" && !value.input) {
        ctx.addIssue({
          code: "custom",
          message:
            "lua stages using pipeline_input require pipeline.input to be configured",
          path: ["stages", index, "input", "source"],
        });
      }

      if (source === "previous_stage" && !hasDependencies) {
        ctx.addIssue({
          code: "custom",
          message:
            "first lua stage cannot use previous_stage without a dependency",
          path: ["stages", index, "input", "source"],
        });
      }
    }
  });
});

export type TurnExampleInput = z.infer<typeof TurnExampleSchema>;
export type TurnExample = TurnExampleInput;
export type StagePromptTemplates = z.infer<typeof StagePromptTemplatesSchema>;
export type SyntheticHistoryTurn = z.infer<typeof SyntheticHistoryTurnSchema>;
export type StageInput = z.infer<typeof StageSchema>;
export type Stage = StageInput;
export type PipelineInputConfig = z.infer<typeof PipelineInputSchema>;
export type PipelineInput = PipelineInputConfig;
export type ValidationRuleInput = z.infer<typeof ValidationRuleSchema>;
export type ValidationRule = ValidationRuleInput;
export type StageValidateInput = z.infer<typeof StageValidateSchema>;
export type PrefixedStringArrayRemap = z.infer<
  typeof PrefixedStringArrayRemapSchema
>;
export type AlpacaRemap = z.infer<typeof AlpacaRemapSchema>;
export type InputRemapInput = z.infer<typeof InputRemapSchema>;
export type InputRemap = InputRemapInput;
export type LuaRuntimeOptionsInput = z.infer<typeof LuaRuntimeOptionsSchema>;
export type PipelineDocumentInput = z.infer<typeof PipelineDocumentSchema>;
export type PipelineDocument = PipelineDocumentInput;
