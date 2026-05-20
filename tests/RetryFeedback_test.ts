import { assertEquals, assertStringIncludes } from "@std/assert";
import { buildRetryFeedbackAppendix } from "../lib/RetryFeedback.ts";

Deno.test("RetryFeedback formats invalid json failures", () => {
  const text = buildRetryFeedbackAppendix({
    attempt: 1,
    maxAttempts: 3,
    failureKind: "invalid_json",
    reason: "Model output is not valid JSON",
  });

  assertStringIncludes(text, "Previous Attempt Failed:");
  assertStringIncludes(text, "- Reason:");
  assertStringIncludes(text, "Next Attempt: 2 of 3");
  assertStringIncludes(
    text,
    "Previous response was not valid JSON parseable by JSON.parse.",
  );
});

Deno.test("RetryFeedback formats validator failures as compact hint reasons", () => {
  const text = buildRetryFeedbackAppendix({
    attempt: 1,
    maxAttempts: 2,
    failureKind: "validator_mismatch",
    reason: "Model output failed stage validators",
    validationIssues: [{
      kind: "min_similarity_to_ref",
      path: "content",
      message:
        "Similarity 0.410 is below minimum 0.450 when compared to ref 'original_target_content'",
      hint:
        "Keep the final answer body semantically anchored to the original target turn.",
      similarityScore: 0.41,
      similarityThreshold: 0.45,
      similarityDistance: 0.04,
      similarityStatus: "close",
      similarityMode: "detailed",
    }],
  });

  assertStringIncludes(text, "Previous Attempt Failed:");
  assertStringIncludes(text, "- Attempt: 1");
  assertStringIncludes(text, "- Reason:");
  assertStringIncludes(text, "Next Attempt: 2 of 2");
  assertStringIncludes(text, "Final Retry:");
  assertStringIncludes(
    text,
    "Keep the final answer body semantically anchored to the original target turn.",
  );
  assertEquals(
    text.includes(
      "Similarity 0.410 is below minimum 0.450 when compared to ref 'original_target_content'",
    ),
    false,
  );
  assertEquals(text.includes("Validation Issues:"), false);
  assertEquals(text.includes("Hints:"), false);
  assertStringIncludes(text, "similarity_score: 0.410");
  assertStringIncludes(text, "threshold: 0.450");
  assertStringIncludes(text, "distance: 0.040");
  assertStringIncludes(text, "status: close");
  assertStringIncludes(text, "similarity_mode: detailed");
});

Deno.test("RetryFeedback includes previous invalid output excerpt for not_regex validators only", () => {
  const text = buildRetryFeedbackAppendix({
    attempt: 2,
    maxAttempts: 3,
    failureKind: "validator_mismatch",
    reason: "Model output failed stage validators",
    previousOutput:
      "Some dialogue <think>private thought</think> trailing dialogue",
    validationIssues: [{
      kind: "not_regex",
      path: "content",
      message: "Value matches forbidden regex '[^\\n]<think>|</think>[^\\n]'",
      hint: "Do not place the <think> block inline with other text.",
    }],
    responseFormat: "text",
  });

  assertStringIncludes(text, "Previous invalid output excerpt:");
  assertStringIncludes(
    text,
    "Some dialogue <think>private thought</think> trailing dialogue",
  );
  assertStringIncludes(
    text,
    "Do not place the <think> block inline with other text.",
  );
  assertEquals(text.includes("Why This Is Wrong:"), false);
  assertEquals(text.includes("Validation Issues:"), false);
  assertEquals(text.includes("Hints:"), false);
});

Deno.test("RetryFeedback does not include previous output excerpt for non not_regex validators", () => {
  const text = buildRetryFeedbackAppendix({
    attempt: 2,
    maxAttempts: 3,
    failureKind: "validator_mismatch",
    reason: "Model output failed stage validators",
    previousOutput:
      "Some dialogue <think>private thought</think> trailing dialogue",
    validationIssues: [{
      kind: "regex",
      path: "content",
      message:
        "Value does not match regex '(?:^|\\n)<think>[\\s\\S]*?</think>(?=\\n|$)'",
      hint: "Put the think block on its own line.",
    }],
    responseFormat: "text",
  });

  assertEquals(text.includes("Why This Is Wrong:"), false);
  assertEquals(text.includes("Previous invalid output excerpt:"), false);
  assertStringIncludes(text, "Put the think block on its own line.");
  assertEquals(
    text.includes(
      "Value does not match regex '(?:^|\\n)<think>[\\s\\S]*?</think>(?=\\n|$)'",
    ),
    false,
  );
});

Deno.test("RetryFeedback formats invalid content payload failures", () => {
  const text = buildRetryFeedbackAppendix({
    attempt: 1,
    failureKind: "invalid_content_output",
    reason: "Turn rewrite output must contain content",
  });

  assertStringIncludes(
    text,
    "The response must be exactly one JSON object containing string field 'content'.",
  );
  assertEquals(text.includes("Validation Issues:"), false);
});

Deno.test("RetryFeedback formats empty text output failures for rewrite retries", () => {
  const text = buildRetryFeedbackAppendix({
    attempt: 1,
    maxAttempts: 2,
    failureKind: "empty_output",
    reason: "Turn rewrite output was empty",
    responseFormat: "text",
  });

  assertStringIncludes(
    text,
    "Previous response was empty or did not contain a usable rewritten turn.",
  );
  assertStringIncludes(text, "Return only the rewritten target turn text.");
  assertStringIncludes(
    text,
    "Do not include explanations, markdown, JSON, or extra wrapper text.",
  );
});
