import type { ValidationIssue } from "./StageValidator.ts";

export type RetryFailureKind =
  | "invalid_json"
  | "invalid_content_output"
  | "empty_output"
  | "constrain_mismatch"
  | "validator_mismatch";

export interface RetryFeedbackInput {
  attempt: number;
  maxAttempts?: number;
  failureKind: RetryFailureKind;
  reason: string;
  validationIssues?: ValidationIssue[];
  responseFormat?: "json" | "text";
  previousOutput?: string;
}

function buildPreviousOutputExcerpt(text: string, maxLength = 400): string {
  const trimmed = text.trim();
  if (trimmed.length <= maxLength) {
    return trimmed;
  }
  return `${trimmed.slice(0, Math.max(0, maxLength - 3)).trimEnd()}...`;
}

function pushReasonBullet(lines: string[], reason: string): void {
  const [firstLine, ...rest] = reason.trim().replaceAll("\r\n", "\n")
    .replaceAll("\r", "\n").split("\n");
  lines.push(`  - ${firstLine ?? ""}`);
  for (const line of rest) {
    lines.push(`    ${line}`);
  }
}

function validationReason(issue: ValidationIssue): string {
  return issue.hint?.trim() ||
    `${
      issue.ruleName?.trim() ? `[${issue.ruleName.trim()}] ` : ""
    }${issue.message}`;
}

function pushSimilarityMetrics(lines: string[], issue: ValidationIssue): void {
  if (
    issue.similarityScore === undefined ||
    issue.similarityThreshold === undefined ||
    issue.similarityDistance === undefined ||
    !issue.similarityStatus
  ) {
    return;
  }

  lines.push(`    similarity_score: ${issue.similarityScore.toFixed(3)}`);
  lines.push(`    threshold: ${issue.similarityThreshold.toFixed(3)}`);
  lines.push(`    distance: ${issue.similarityDistance.toFixed(3)}`);
  lines.push(`    status: ${issue.similarityStatus}`);
  if (issue.similarityMode) {
    lines.push(`    similarity_mode: ${issue.similarityMode}`);
  }
}

export function buildRetryFeedbackAppendix(
  input: RetryFeedbackInput,
): string {
  const notRegexIssues = (input.validationIssues ?? []).filter((issue) =>
    issue.kind === "not_regex"
  );
  const shouldIncludePreviousOutput = notRegexIssues.length > 0 &&
    typeof input.previousOutput === "string" && input.previousOutput.trim()
        .length > 0;
  const responseFormat = input.responseFormat ?? "json";
  const nextAttempt = input.maxAttempts !== undefined
    ? Math.min(input.attempt + 1, input.maxAttempts)
    : input.attempt + 1;
  const isFinalRetry = input.maxAttempts !== undefined &&
    nextAttempt >= input.maxAttempts;
  const lines = [
    "Previous Attempt Failed:",
    `- Attempt: ${input.attempt}`,
    "- Reason:",
  ];

  if (input.failureKind === "invalid_json") {
    pushReasonBullet(
      lines,
      "Previous response was not valid JSON parseable by JSON.parse.",
    );
  } else if (input.failureKind === "invalid_content_output") {
    pushReasonBullet(
      lines,
      "The response must be exactly one JSON object containing string field 'content'.",
    );
  } else if (input.failureKind === "empty_output") {
    pushReasonBullet(
      lines,
      "Previous response was empty or did not contain a usable rewritten turn.",
    );
  } else if (input.validationIssues?.length) {
    const emittedReasons = new Set<string>();
    for (const issue of input.validationIssues) {
      const reason = validationReason(issue);
      if (!emittedReasons.has(reason)) {
        pushReasonBullet(lines, reason);
        emittedReasons.add(reason);
      }
      pushSimilarityMetrics(lines, issue);
    }
  } else {
    pushReasonBullet(lines, input.reason);
  }

  if (shouldIncludePreviousOutput) {
    pushReasonBullet(
      lines,
      `Previous invalid output excerpt: ${
        buildPreviousOutputExcerpt(input.previousOutput!)
      }`,
    );
  }

  lines.push(
    `- Next Attempt: ${nextAttempt}${
      input.maxAttempts !== undefined ? ` of ${input.maxAttempts}` : ""
    }`,
  );

  if (isFinalRetry) {
    lines.push(
      "- Final Retry: Prioritize satisfying the reason above exactly.",
    );
  }

  if (responseFormat === "text") {
    lines.push("- Return only the rewritten target turn text.");
    lines.push(
      "- Do not include explanations, markdown, JSON, or extra wrapper text.",
    );
  } else {
    lines.push("- Return only the required JSON shape.");
    lines.push("- Do not include explanations, markdown, or extra text.");
  }

  return lines.join("\n");
}
