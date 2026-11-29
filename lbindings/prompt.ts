import { LuaBinder, LuaBinding, LuaBindings } from "LuaBridge";
import { isRecord } from "./internal/values.ts";
import { coerceList } from "./internal/lists.ts";
import { TextTemplate } from "../lib/TextTemplate.ts";

@LuaBinder({ namespace: "Prompt", readonly: true })
export class PromptBindings extends LuaBindings {
  @LuaBinding({ isAsync: true })
  static render(
    template: unknown,
    args?: unknown,
    ...positional: unknown[]
  ): Promise<string> {
    return new TextTemplate(String(template ?? "")).render(
      isRecord(args) ? args : {},
      positional,
    );
  }

  @LuaBinding()
  static bullets(list: unknown) {
    return coerceList(list, "Prompt.bullets").map((item) => `- ${String(item)}`)
      .join(
        "\n",
      );
  }

  @LuaBinding()
  static numbered(list: unknown) {
    return coerceList(list, "Prompt.numbered").map((item, index) =>
      `${index + 1}. ${String(item)}`
    ).join("\n");
  }

  @LuaBinding()
  static codeFence(text: unknown, lang?: unknown) {
    const language = lang === undefined ? "" : String(lang);
    return `\`\`\`${language}\n${String(text ?? "")}\n\`\`\``;
  }

  @LuaBinding()
  static join(parts: unknown) {
    return coerceList(parts, "Prompt.join").map((item) =>
      String(item ?? "").trim()
    )
      .filter((item) => item.length > 0).join("\n\n");
  }
}
