/**
 * Canonical 33-hook bit indices shared with `crates/pi-js-plugin/src/manifest.rs`.
 *
 * Uses `bigint` shifts internally so bit 32 (`session_tree`) never suffers
 * 32-bit signed bitwise truncation in JavaScript, while fitting well inside
 * IEEE-754 `Number.MAX_SAFE_INTEGER` (2^53 - 1).
 */
export const ORDERED_JS_HOOKS = [
  // Agent hooks (bits 0..16)
  "input",
  "before_agent_start",
  "agent_start",
  "agent_end",
  "agent_settled",
  "agent_before_settle",
  "turn_start",
  "turn_end",
  "message_start",
  "message_update",
  "message_end",
  "tool_execution_start",
  "tool_execution_update",
  "tool_execution_end",
  "context",
  "tool_call",
  "tool_result",
  // Provider hooks (bits 17..19)
  "before_provider_request",
  "before_provider_headers",
  "after_provider_response",
  // Session hooks (bits 20..32)
  "session_start",
  "model_select",
  "thinking_level_select",
  "user_bash",
  "session_info_changed",
  "session_before_switch",
  "session_before_fork",
  "session_before_compact",
  "session_compact",
  "session_compact_failed",
  "session_shutdown",
  "session_before_tree",
  "session_tree",
] as const;

const HOOK_BITS: ReadonlyMap<string, bigint> = new Map(
  ORDERED_JS_HOOKS.map((hook, index) => [hook, 1n << BigInt(index)]),
);

export function jsHookBit(hook: string): bigint | undefined {
  return HOOK_BITS.get(hook);
}
