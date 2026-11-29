import { z } from "zod";
import {
  type ConstrainSchemaNode,
  ConstrainSchemaNodeSchema,
} from "../structures/TaskSchema.ts";

function formatPath(path: Array<PropertyKey>): string {
  if (path.length === 0) return "root";
  return path.map((part) => String(part)).join(".");
}

function applyQualifiers(
  schema: z.ZodType,
  node: { optional?: boolean; nullable?: boolean },
): z.ZodType {
  let next = schema;
  if (node.nullable) next = next.nullable();
  if (node.optional) next = next.optional();
  return next;
}

function nodeToZod(
  node: ConstrainSchemaNode,
  path: Array<string | number>,
): z.ZodType {
  const location = formatPath(path);

  if (node.type === "string") {
    let schema = z.string();
    if (node.minLength !== undefined) schema = schema.min(node.minLength);
    if (node.maxLength !== undefined) schema = schema.max(node.maxLength);
    if (node.pattern !== undefined) {
      try {
        schema = schema.regex(new RegExp(node.pattern));
      } catch (error) {
        throw new Error(
          `Invalid constrain declaration at ${location}: invalid regex pattern`,
          { cause: error },
        );
      }
    }
    return applyQualifiers(schema, node);
  }

  if (node.type === "number") {
    let schema = z.number();
    if (node.int) schema = schema.int();
    if (node.min !== undefined) schema = schema.min(node.min);
    if (node.max !== undefined) schema = schema.max(node.max);
    return applyQualifiers(schema, node);
  }

  if (node.type === "boolean") {
    return applyQualifiers(z.boolean(), node);
  }

  if (node.type === "literal") {
    return applyQualifiers(z.literal(node.value), node);
  }

  if (node.type === "enum") {
    const values = node.values;
    const allStrings = values.every((value) => typeof value === "string");
    if (allStrings) {
      const stringValues = values as [string, ...string[]];
      return applyQualifiers(z.enum(stringValues), node);
    }
    const literalSchemas = values.map((value) => z.literal(value));
    const unionSchema = literalSchemas.length === 1
      ? literalSchemas[0]
      : z.union(
        literalSchemas as unknown as [z.ZodType, z.ZodType, ...z.ZodType[]],
      );
    return applyQualifiers(unionSchema, node);
  }

  if (node.type === "array") {
    let schema = z.array(nodeToZod(node.items, [...path, "items"]));
    if (node.minItems !== undefined) schema = schema.min(node.minItems);
    if (node.maxItems !== undefined) schema = schema.max(node.maxItems);
    return applyQualifiers(schema, node);
  }

  const shape: Record<string, z.ZodType> = {};
  for (const [key, value] of Object.entries(node.shape)) {
    shape[key] = nodeToZod(value, [...path, key]);
  }
  const objectSchema = node.additionalProperties === false
    ? z.strictObject(shape)
    : node.additionalProperties === true
    ? z.looseObject(shape)
    : z.object(shape);
  return applyQualifiers(objectSchema, node);
}

export function constrainToZodSchema(constrain: unknown): z.ZodType {
  const parsed = ConstrainSchemaNodeSchema.safeParse(constrain);
  if (!parsed.success) {
    const message = parsed.error.issues
      .map((issue) => `${formatPath(issue.path)}: ${issue.message}`)
      .join("; ");
    throw new Error(
      `Invalid constrain declaration: ${
        message || "expected typed schema node"
      }`,
      { cause: parsed.error },
    );
  }

  return nodeToZod(parsed.data, []);
}
