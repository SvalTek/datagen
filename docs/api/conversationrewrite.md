# ConversationRewrite — Record Rewrite Engine

**File:** `lib/ConversationRewrite.ts`

## Overview

Rewrites selected turns inside conversation-shaped records while preserving the
record structure. It supports per-turn preprocessing/postprocessing, streaming,
Datagen-owned validation and retries, warnings, and LLM run metadata.

## Public API

`rewriteConversationRecord(input: RewriteConversationRecordInput): Promise<ConversationRewriteResult>`

Accepts a structured options object containing `record`, `stage`,
`agentFactory`, and optional `textAgentFactory`, `completionOptions`,
`workflowPath`, `pipelineRuntime`, `initialContext`, `outputsByStage`,
`pipelineInputRecords`, `stageIndex`, `recordIndex`, `streamModelCalls`,
`onToken`, `llmRunsByStage`, and `abortSignal`.

## Prompt behavior

For each target turn:

- Datagen's rewrite contract is the Agent `systemPrompt`, with `stage.system`
  appended after the agent role
- all actual preceding dataset turns are passed as separate role-bearing
  messages
- `<context>`, `<examples>`, `<rules>`, `<instructions>`, and
  `<previous_attempt>` precede `<target_turn>` in the final user message
- the current target is the last content in the default prompt

Earlier rewritten turns are present because they are now part of the source
record, not because the Agent retains generated history. `includeHistory` is
therefore invalid for `conversation_rewrite`.

## Output & Failure behavior

`normalizeRewriteOutput` strips only one outer `<target_turn>` wrapper or one
single surrounding markdown code fence while preserving multi-code-block
assistant replies intact. Datagen owns retry eligibility and feedback. Failed
model, empty-output, postprocessing, and validation attempts do not mutate later
source turns. Non-fatal turn failures preserve the original target and produce
warnings (while `validate.onFailure: "warn"` accepts the rewritten turn with a
warning); authorization failures and aborts stop the stage.

## Dependencies

- `ConversationRewriteAgent` for text and streaming execution
- `context_compiler.ts` for semantic prompt/message construction
- `LuaStageRuntime` for optional turn preprocessing and postprocessing
- `StageValidator` and `RetryFeedback` for acceptance and correction feedback
