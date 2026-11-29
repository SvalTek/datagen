# ModelJson — JSON Repair Pipeline

**File:** `lib/ModelJson.ts` (309 lines)

## Overview

Multi-strategy JSON repair pipeline for recovering structured data from LLM text
output. LLMs frequently produce malformed JSON (code fences, trailing commas,
truncated output, concatenated objects) — this module attempts 7 heuristic
strategies in sequence.

## Repair Strategies

| Step | Strategy              | Description                                              |
| ---- | --------------------- | -------------------------------------------------------- |
| 1    | Strip fences          | Remove markdown code fences (\`\`\`json ... \`\`\`)      |
| 2    | Balanced substring    | Find the balanced-brace substring of the input           |
| 3    | Score split/merge     | Score candidate split/merge points for concatenated JSON |
| 4    | Remove backticks      | Strip lone backtick characters                           |
| 5    | jsonrepair            | Apply `jsonrepair` library for common JSON errors        |
| 6    | Array-of-objects join | If output is array-of-objects, join and retry            |
| 7    | Final jsonrepair      | Last-resort repair attempt                               |

## Known Issues

- No instrumentation reporting which strategy succeeded — hard to debug silent
  degradation
- No JSON Schema validation against expected output type — any valid JSON passes
  even if structurally wrong
- 7 heuristic strategies suggest the LLM output is unreliable; consider
  structured output (JSON mode) as primary path

## Testing

- Tests via `ModelJson_test.ts` — covers all repair strategies with
  representative malformed inputs
