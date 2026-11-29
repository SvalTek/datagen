import { assertEquals, assertThrows } from "@std/assert";
import {
  deleteValueAtPath,
  getValueAtPath,
  setValueAtPathClone,
  setValueAtPathCloneOrCreate,
  setValueAtPathCreate,
} from "../lib/ObjectPath.ts";

Deno.test("getValueAtPath resolves top-level and nested paths", () => {
  const record = {
    conversations: [{ from: "human", value: "hi" }],
    meta: {
      info: {
        id: "abc",
      },
    },
  };

  assertEquals(getValueAtPath(record, "conversations"), record.conversations);
  assertEquals(getValueAtPath(record, "meta.info.id"), "abc");
});

Deno.test("setValueAtPathClone updates cloned object only", () => {
  const record = {
    meta: {
      info: {
        id: "abc",
      },
    },
  };

  const updated = setValueAtPathClone(record, "meta.info.id", "xyz");
  assertEquals(updated.meta.info.id, "xyz");
  assertEquals(record.meta.info.id, "abc");
});

Deno.test("setValueAtPathCloneOrCreate creates intermediate objects when parts are missing", () => {
  const record = { meta: {} };
  const updated = setValueAtPathCloneOrCreate(
    record,
    "meta.info.id",
    "hello",
  );
  assertEquals((updated as Record<string, unknown>).meta, {
    info: { id: "hello" },
  });
  assertEquals(record, { meta: {} });
});

Deno.test("setValueAtPathCloneOrCreate overwrites existing values", () => {
  const record = { meta: { info: { id: "old" } } };
  const updated = setValueAtPathCloneOrCreate(
    record,
    "meta.info.id",
    "new",
  );
  assertEquals(
    (updated as Record<string, unknown>).meta,
    { info: { id: "new" } },
  );
  assertEquals(record.meta.info.id, "old");
});

Deno.test("setValueAtPathCloneOrCreate throws on non-traversable intermediate", () => {
  const record = { meta: "scalar" };
  assertThrows(
    () => setValueAtPathCloneOrCreate(record, "meta.info.id", "val"),
    Error,
  );
});

Deno.test("setValueAtPathCreate clones the value and defaults root to {}", () => {
  const nested = { inner: "data" };
  const updated = setValueAtPathCreate(undefined, "a.b", nested);
  assertEquals(updated, { a: { b: { inner: "data" } } });
  // Verify value was cloned, not the same reference
  (nested as Record<string, unknown>).inner = "mutated";
  assertEquals(updated, { a: { b: { inner: "data" } } });
});

Deno.test("setValueAtPathCreate returns cloned value for empty path", () => {
  const arr = [1, 2, 3];
  const result = setValueAtPathCreate({}, "", arr);
  assertEquals(result, [1, 2, 3]);
  // Verify it's a clone
  (result as number[]).push(4);
  assertEquals(arr.length, 3);
});

Deno.test("deleteValueAtPath removes a nested key without mutating original", () => {
  const record = { a: { b: 1, c: 2 } };
  const updated = deleteValueAtPath(record, "a.b");
  assertEquals(updated, { a: { c: 2 } });
  assertEquals(record, { a: { b: 1, c: 2 } });
});

Deno.test("deleteValueAtPath silently returns clone when path does not exist", () => {
  const record = { a: { b: 1 } };
  const updated = deleteValueAtPath(record, "x.y.z");
  assertEquals(updated, record);
});

Deno.test("deleteValueAtPath handles undefined root", () => {
  const updated = deleteValueAtPath(undefined, "a.b");
  assertEquals(updated, {});
});

Deno.test("object path helpers fail on missing or invalid paths", () => {
  assertThrows(() => getValueAtPath({ meta: {} }, "meta.info.id"), Error);
  assertThrows(
    () => getValueAtPath({ conversations: {} }, "conversations.0"),
    Error,
  );
  assertThrows(() => getValueAtPath({}, "toString"), Error);
  assertThrows(
    () => setValueAtPathCloneOrCreate({}, "__proto__.polluted", "yes"),
    Error,
  );
  assertThrows(
    () => setValueAtPathCreate({}, "constructor.prototype.polluted", "yes"),
    Error,
  );
  assertThrows(() => deleteValueAtPath({}, "__proto__.toString"), Error);
  assertEquals(({} as Record<string, unknown>).polluted, undefined);
});
