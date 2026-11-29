/**
 * Copyright (C) 2026 Theros <https://github.com/therosin>
 *
 * This file is part of Datagen.
 *
 * Datagen is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 */

import type { ConfigureOptions, Environment } from "nunjucks";
import type { LlmRunsByStage } from "./llm/types.ts";

let nunjucksEnvPromise: Promise<Environment> | null = null;

async function getNunjucksEnv(): Promise<Environment> {
  if (nunjucksEnvPromise) return await nunjucksEnvPromise;

  nunjucksEnvPromise = (async () => {
    const nunjucks = await import("nunjucks");
    return new nunjucks.Environment(
      [],
      {
        autoescape: false,
        trimBlocks: true,
        lstripBlocks: true,
        throwOnUndefined: false,
      } satisfies ConfigureOptions,
    );
  })().catch((error) => {
    nunjucksEnvPromise = null;
    throw error;
  });

  return await nunjucksEnvPromise;
}

/** Context available when rendering stage fields. */
export interface StageTemplateContext {
  initialContext?: unknown;
  currentIterItem?: unknown;
  priorStageOutputs?: Array<{ stageIdentifier: string; output: unknown }>;
  pipelineInputRecords?: unknown[];
  llmRunsByStage?: LlmRunsByStage;
  stage?: { identifier: string; index: number };
}

/** Render an inline Nunjucks template with an arbitrary context object. */
export async function renderNunjucksTemplate(
  template: string,
  context: Record<string, unknown>,
): Promise<string> {
  const env = await getNunjucksEnv();
  return env.renderString(template, context);
}

/** Render a stage field containing optional Nunjucks expressions. */
export async function renderStageField(
  fieldValue: string,
  context: StageTemplateContext,
): Promise<string> {
  const outputsByStage: Record<string, unknown> = {};
  for (const prior of context.priorStageOutputs ?? []) {
    outputsByStage[prior.stageIdentifier] = prior.output;
  }

  const templateContext: Record<string, unknown> = {
    outputsByStage,
  };
  if (context.initialContext !== undefined) {
    templateContext.initialContext = context.initialContext;
  }
  if (context.currentIterItem !== undefined) {
    templateContext.currentIterItem = context.currentIterItem;
  }
  if (context.pipelineInputRecords !== undefined) {
    templateContext.pipelineInputRecords = context.pipelineInputRecords;
  }
  if (context.llmRunsByStage !== undefined) {
    templateContext.llmRunsByStage = context.llmRunsByStage;
  }
  if (context.stage !== undefined) templateContext.stage = context.stage;

  return await renderNunjucksTemplate(fieldValue, templateContext);
}
