# ChatSession — LLM Chat Transport

**File:** `lib/ChatSession.ts` (1,287 lines)

## Overview

ChatSession manages communication with LLM backends for pipeline stages running in `llm` and `agent` modes. It supports a dual transport architecture:

1. **Legacy HTTP/SSE transport** — direct HTTP POST with SSE streaming for Ollama and KoboldCPP
2. **AI SDK transport** — `@ai-sdk/*` providers (OpenAI, Anthropic, Google) via `generateText`/`streamText`

## Provider Discovery

Provider detection is URL-pattern-based:
- URLs containing `kobold` → KoboldCPP protocol
- URLs containing `ollama` → Ollama protocol  
- OpenAI-compatible endpoints → detected by absence of the above
- AI SDK providers → configured explicitly via `chat.provider`

## Key Functions

| Function | Purpose |
|---|---|
| `chat(messages, opts)` | Main entry point — sends messages, returns text response |
| `chatStream(messages, opts)` | Streaming variant — yields tokens as they arrive |
| `resolveModelConfig(stage, pipeline)` | Merges stage config with pipeline defaults |
| `buildPrompt(template, context)` | Renders Nunjucks prompt template |

## Transport Internals

### Legacy Transport (Ollama/KoboldCPP)
- Manual HTTP request with `fetch()`
- SSE stream parsing for token-by-token output
- KoboldCPP uses JSON RPC format with regex extraction from text responses

### AI SDK Transport
- Wraps `generateText()` and `streamText()` from `ai` package
- Uses `as any` casts to bridge between SDK types and internal `ChatMessage` format
- Supports tool-calling in agent mode via `maxSteps`

## Known Issues

- **Type safety:** 6 `as any` casts, primarily around AI SDK stream type conversion
- **Empty catch:** 2 silent `catch {}` blocks (stream cancellation cleanup — acceptable but undocumented)
- **KoboldCPP regex parsing:** Relies on fragile regex patterns for text extraction from model output
- **Transport branching:** Changes to `ChatMessage` type affect both transport paths differently

## Testing

- Unit tests via `ChatSession_test.ts`
- Live integration tests via `ChatSession.live_test.ts` (opt-in via `DENO_LIVE_TEST` env var)
