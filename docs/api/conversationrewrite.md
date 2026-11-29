# ConversationRewrite — Record Rewrite Engine

**File:** `lib/ConversationRewrite.ts`

## Overview

Rewrites selected turns inside conversation-shaped records while preserving the
record structure. It supports per-turn preprocessing/postprocessing, streaming,
Datagen-owned validation and retries, warnings, and LLM run metadata.

## Prompt behavior

For each target turn:

- Datagen's rewrite contract is the Agent `systemPrompt`
- `stage.system` and `stage.examples` become Agent instructions
- all actual preceding dataset turns are passed as separate role-bearing
  messages
- `context`, rules, retry feedback, and `stage.instructions` precede the current
  target in the final user message
- the current target is the last content in the default prompt

Earlier rewritten turns are present because they are now part of the source
record, not because the Agent retains generated history. `includeHistory` is
therefore invalid for `conversation_rewrite`.

## Failure behavior

Datagen owns retry eligibility and feedback. Failed model, empty-output,
postprocessing, and validation attempts do not mutate later source turns.
Non-fatal turn failures preserve the original target and produce warnings;
authorization failures stop the stage.

## Dependencies

- `ConversationRewriteAgent` for text and streaming execution
- `context_compiler.ts` for semantic prompt/message construction
- `LuaStageRuntime` for optional turn preprocessing and postprocessing
- `StageValidator` and `RetryFeedback` for acceptance and correction feedback
