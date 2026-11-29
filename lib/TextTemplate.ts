interface TemplateArgs {
  [key: string]: unknown;
}

export interface TextTemplate {
  (args?: TemplateArgs, ...positional: unknown[]): Promise<string>;

  template: string;
  render(args?: TemplateArgs, positional?: unknown[]): Promise<string>;

  toString(): string;
  clone(): TextTemplate;

  indent(level: number): TextTemplate;
  trimLines(): TextTemplate;
}

function trimEdgeNewline(template: string): string {
  let out = template;
  if (out.startsWith("\r\n")) out = out.slice(2);
  else if (out.startsWith("\n")) out = out.slice(1);
  if (out.endsWith("\r\n")) out = out.slice(0, -2);
  else if (out.endsWith("\n")) out = out.slice(0, -1);
  return out;
}

export class TextTemplate extends Function {
  public template: string;

  constructor(template: string) {
    super();
    this.template = trimEdgeNewline(template);

    const self = this;

    const fn = async function (
      args: TemplateArgs = {},
      ...positional: unknown[]
    ) {
      return await self.render(args, positional);
    };

    const proxy = new Proxy(fn as unknown as TextTemplate, {
      get(_t, prop) {
        const member = (self as unknown as Record<PropertyKey, unknown>)[prop];
        return typeof member === "function" ? member.bind(self) : member;
      },
      set(_t, prop, value) {
        (self as unknown as Record<PropertyKey, unknown>)[prop] = value;
        return true;
      },
      apply(target, _thisArg, argArray) {
        return (target as (...args: unknown[]) => unknown)(...argArray);
      },
    });

    Object.setPrototypeOf(proxy, new.target.prototype);
    return proxy;
  }

  public async render(
    args: TemplateArgs = {},
    positional: unknown[] = [],
  ): Promise<string> {
    const entries = Object.entries(args);

    // ---- Stage 1: resolve all values in parallel ----
    const resolvedEntries = await Promise.all(
      entries.map(async ([key, value]) => {
        let resolved = value;

        if (typeof value === "function") {
          const filtered: TemplateArgs = { ...args };
          delete filtered[key];
          resolved = (value as (...a: unknown[]) => unknown)(
            filtered,
            ...positional,
          );
        }

        resolved = await resolved;
        return [key, String(resolved)] as const;
      }),
    );

    const resolvedMap = new Map<string, string>(resolvedEntries);
    const spreadValue = positional.map((v) => String(v)).join(" ");

    // ---- Stage 2: single-pass tokenized replacement ----
    return this.template.replace(
      /\{([^{}]+)\}|\$\{\.\.\.\}|\$(\d+)/g,
      (match, namedKey?: string, posIdx?: string) => {
        if (namedKey !== undefined) {
          return resolvedMap.has(namedKey) ? resolvedMap.get(namedKey)! : match;
        }
        if (posIdx !== undefined) {
          const i = parseInt(posIdx, 10) - 1;
          return positional[i] !== undefined ? String(positional[i]) : match;
        }
        return spreadValue;
      },
    );
  }

  public override toString(): string {
    throw new Error("Use await template() instead of toString()");
  }

  public [Symbol.toPrimitive]() {
    return this.template;
  }

  public clone(): TextTemplate {
    return new (this.constructor as new (t: string) => TextTemplate)(
      this.template,
    );
  }

  public indent(level: number): TextTemplate {
    const pad = " ".repeat(level);
    return new (this.constructor as new (t: string) => TextTemplate)(
      this.template
        .split("\n")
        .map((line) => (line.trim() ? pad + line : line))
        .join("\n"),
    );
  }

  public trimLines(): TextTemplate {
    return new (this.constructor as new (t: string) => TextTemplate)(
      this.template.split("\n").map((l) => l.trimEnd()).join("\n"),
    );
  }
}

// Example usage:
// const tmpl = new TextTemplate(`Hello, {name}!`);
// console.log(await tmpl({ name: "Alice" }));
// Output:
// "Hello, Alice!"
//----
// Templates can be combined and nested, tey also support async functions and positional arguments
// This can be used to create complex templates that can be rendered with dynamic data.
// Example:
// const greeting = new TextTemplate(`Hello, {name}!`);
// const farewell = new TextTemplate(`Goodbye, {name}!`);
// const combined = new TextTemplate(`${greeting}\n${farewell}`);
// console.log(await combined({ name: "Bob" }));
// Output:
// Hello, Bob!
// Goodbye, Bob!
//----
// This allows to create some powerful templates that can be used in various contexts, such as generating emails, reports, or even code.
// The following example shows how to create a template that generates an email with dynamic content:
//
// const emailTemplate = new TextTemplate(`
// Dear {recipient},
// It has come to our attention that {issue} occurred on {date}.
// We are working to resolve this issue as soon as possible.
// Thank you for your patience.
// Best regards,
// {sender}
// `);
//
// Combine this with another template for the issue description:
//
// const issueTemplate = new TextTemplate(`
// The issue is described as follows:
// {description}
// `);
//
// Then you can render the email with the issue description:
//
// const emailContent = await emailTemplate({
//   recipient: "John Doe",
//   issue: issueTemplate({ description: "The server went down due to unexpected traffic spikes." }),
//   date: "2024-06-01",
//   sender: "Support Team"
// })
// console.log(emailContent);
// Output:
// Dear John Doe,
// It has come to our attention that The issue is described as follows:
// The server went down due to unexpected traffic spikes. occurred on 2024-06-01.
// We are working to resolve this issue as soon as possible.
// Thank you for your patience.
// Best regards,
// Support Team
//----
// This demonstrates how the TextTemplate class can create complex templates that can be rendered with dynamic data, including nested templates and async functions.

// const greeting = new TextTemplate(`Hello, {name}!`);
// const farewell = new TextTemplate(`Goodbye, {name}!`);
// const combined = new TextTemplate(`${greeting}\n${farewell}`);
// console.log(await combined({ name: "Bob" }));
