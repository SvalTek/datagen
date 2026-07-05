# ConversationRewrite — Record Rewrite Engine

**File:** `lib/ConversationRewrite.ts` (1,081 lines)

## Overview

Record-by-record rewrite engine that processes each record in a dataset through an LLM with retry and validation loops. Used for tasks like dataset augmentation, reformatting, and quality improvement.

## Key Functions

| Function | Purpose |
|---|---|
| `run(dataset, opts)` | Main entry — iterates records, applies rewrite per record |
| `rewriteRecord(record, context)` | Single record rewrite with retry loop |
| `validateOutput(original, rewritten)` | Checks rewritten output meets quality criteria |

## Retry Logic
- Configurable max retries per record
- Exponential backoff between retries
- Partial output handling — salvages valid portions of failed attempts

## Known Issues
- 3 empty `catch {}` blocks — context setting failures silently lost
- Single monolithic execution path at 1,081 lines
- No streaming output — all records must complete before results available
- Retry feedback (`RetryFeedback.ts`) swallows parsing errors

## Dependencies
- `WorkflowRuntime` for checkpoint integration
- `ChatSession` for LLM calls
- `RetryFeedback` for retry signal parsing
