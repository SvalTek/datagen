# LuaStageRuntime — Lua Script Execution

**File:** `lib/LuaStageRuntime.ts` (~1,200 lines)

## Overview

Executes Lua scripts within pipeline stages (`lua` mode). Uses LuaBridge for Deno-to-Lua integration. Supports:
- Inline Lua code or external script files
- Function entry points with record-level access
- Lua-side dot-path traversal for dataset field access

## Key Functions

| Function | Purpose |
|---|---|
| `runLuaStage(script, record, context)` | Execute Lua function against a single record |
| `compileScript(source)` | Pre-compile Lua script for repeated execution |
| `callFunction(name, args)` | Call a named Lua function from Deno |
| `getField(path)` | Access nested Lua table fields via dot-path |

## Known Issues
- **6 empty `catch {}` blocks** — highest density in the codebase; Lua errors are silently swallowed
- **No sandboxing** — Lua scripts share runtime internals; malicious scripts have full access to Lua standard library
- **No timeout enforcement** — runaway Lua scripts block the pipeline indefinitely
- Triple-dot-path traversal reimplemented here (duplicate of `ObjectPath.ts`)
- Lua state is reused across stages — global namespace pollution between scripts

## Security
**P0 concern:** Lua runtime executes arbitrary code from pipeline YAML files. If pipelines come from untrusted sources, this is an RCE vector. Mitigation:
- Wrap each stage in a fresh Lua state
- Restrict available Lua libraries
- Add timeout guardrails
- Log all Lua execution errors

## Testing
- No unit tests found for LuaStageRuntime
