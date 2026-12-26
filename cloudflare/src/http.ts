/** The job API's JSON answers, and the one reading of a JSON object body. Pure: no I/O. */
import { classOf, httpStatusOf, messageOf, type ErrorReceipt } from "../../src/runtime/error-class.ts";

export function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

/** A failure as an answer says it: its class, and its message cut to what a job record holds. */
export function failureOf(error: unknown): ErrorReceipt {
  return { error: messageOf(error).slice(0, 500), errorClass: classOf(error) };
}

/**
 * An error answer: `error`, its `errorClass`, and what else `failure` carries. Its status is its
 * class's (`httpStatusOf`), unless HTTP has one that says more of this refusal and the route
 * names it: 401, 403, 404, 409 or 413.
 */
export function errorJson(failure: ErrorReceipt & Readonly<Record<string, unknown>>, status: number = httpStatusOf(failure.errorClass)): Response {
  return json(failure, status);
}

/** A request the caller got wrong, answered with the status of `bad_input` or the route's own. */
export function badRequest(error: string, status?: 401 | 403 | 404 | 409): Response {
  return errorJson({ error, errorClass: "bad_input" }, status);
}

export type ParsedObject = { kind: "ok"; value: Record<string, unknown> } | { kind: "invalid"; error: string };

/** `text` as a JSON object, or why it is not one. */
export function parseJsonObject(text: string): ParsedObject {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return { kind: "invalid", error: "body is not valid JSON" };
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) return { kind: "invalid", error: "body must be a JSON object" };
  return { kind: "ok", value: value as Record<string, unknown> };
}
