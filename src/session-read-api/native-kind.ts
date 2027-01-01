/** Native block metadata for object-backed reads; never inferred from display text. */
export type NativeKind = "text" | "thinking" | "tool_use" | "tool_result";

const object = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

export function knownNativeKind(value: unknown): NativeKind | undefined {
  switch (value) {
    case "text":
    case "thinking":
    case "tool_use":
    case "tool_result":
      return value;
    default:
      return undefined;
  }
}

/** The raw projection retains the delivery payload, including historical rows. */
export function nativeKindOf(row: unknown): NativeKind | undefined {
  if (!object(row) || row.kind !== "session_event" || !object(row.record) ||
      !object(row.record.payload)) return undefined;
  return knownNativeKind(row.record.payload.kind);
}

/** Attach only ephemeral read metadata; the persistent search index is unchanged. */
export function withNativeKind<T extends object>(event: T, raw: unknown): T & { native_kind?: NativeKind } {
  const kind = nativeKindOf(raw);
  return kind === undefined ? event : { ...event, native_kind: kind };
}
