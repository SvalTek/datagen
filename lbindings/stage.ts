import {
  type BindingContext,
  LuaBinder,
  LuaBinding,
  LuaBindings,
} from "LuaBridge";

import type { StageBindingContext } from "./types.ts";

@LuaBinder({ namespace: "Stage", readonly: true })
export class StageBindings extends LuaBindings {
  constructor(ctx: BindingContext, private readonly host: StageBindingContext) {
    super(ctx);
  }
  @LuaBinding()
  static input(this: StageBindings) {
    return this.host.context.stageInput;
  }

  @LuaBinding()
  static initialContext(this: StageBindings) {
    return this.host.context.initialContext;
  }

  @LuaBinding()
  static output(this: StageBindings, stageId: unknown) {
    if (typeof stageId !== "string" || !stageId.trim()) return undefined;
    return this.host.context.outputsByStage[stageId.trim()];
  }

  @LuaBinding()
  static outputs(this: StageBindings) {
    return this.host.context.outputsByStage;
  }

  @LuaBinding()
  static info(this: StageBindings) {
    return ({
      id: this.host.stageIdentifier,
      index: this.host.stageIndex,
      workflowPath: this.host.workflowPath,
      scriptPath: this.host.resolvedFilePath ?? null,
      runtime: structuredClone(this.host.runtime),
    });
  }
}
