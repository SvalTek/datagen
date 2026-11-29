import {
  type BindingContext,
  LuaBinder,
  LuaBinding,
  LuaBindings,
} from "LuaBridge";
import { assertSerializable } from "./internal/values.ts";
import { LuaDiagnostics } from "./types.ts";

@LuaBinder({ namespace: "Diagnostics", readonly: true })
export class DiagnosticsBindings extends LuaBindings {
  constructor(
    ctx: BindingContext,
    private readonly diagnostics: LuaDiagnostics,
  ) {
    super(ctx);
  }
  @LuaBinding()
  static warning(this: DiagnosticsBindings, kind: unknown, message: unknown) {
    if (typeof kind !== "string" || !kind.trim()) {
      throw new Error("Diagnostics.warning requires a non-empty warning kind");
    }
    this.diagnostics.warnings.push({
      kind: kind.trim(),
      message: typeof message === "string" ? message : String(message ?? ""),
    });
  }

  @LuaBinding()
  static info(this: DiagnosticsBindings, kind: unknown, message: unknown) {
    if (typeof kind !== "string" || !kind.trim()) {
      throw new Error("Diagnostics.info requires a non-empty info kind");
    }
    this.diagnostics.infos.push({
      kind: kind.trim(),
      message: typeof message === "string" ? message : String(message ?? ""),
    });
  }

  @LuaBinding()
  static metric(this: DiagnosticsBindings, name: unknown, value: unknown) {
    if (typeof name !== "string" || !name.trim()) {
      throw new Error("Diagnostics.metric requires a non-empty metric name");
    }
    if (typeof value !== "number" || !Number.isFinite(value)) {
      throw new Error(
        `Diagnostics.metric requires a finite numeric value for '${name}'`,
      );
    }
    this.diagnostics.metrics.push({ name: name.trim(), value });
  }

  @LuaBinding()
  static note(this: DiagnosticsBindings, kind: unknown, value: unknown) {
    if (typeof kind !== "string" || !kind.trim()) {
      throw new Error("Diagnostics.note requires a non-empty note kind");
    }
    assertSerializable(value, "Diagnostics.note value");
    this.diagnostics.notes.push({ kind: kind.trim(), value });
  }

  @LuaBinding()
  static debug(this: DiagnosticsBindings, label: unknown, value: unknown) {
    if (typeof label !== "string" || !label.trim()) {
      throw new Error("Diagnostics.debug requires a non-empty debug label");
    }
    assertSerializable(value, "Diagnostics.debug value");
    this.diagnostics.debugEntries.push({ label: label.trim(), value });
  }
}
