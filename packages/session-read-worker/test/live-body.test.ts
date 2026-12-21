/** The Worker's live-stream wrapper (src/index.ts whenBodyEnds): tenant cleanup runs exactly once on every ending. */
import { expect, test } from "vitest";
import { whenBodyEnds } from "../src/index.ts";

function inner() {
  let control!: ReadableStreamDefaultController<Uint8Array>;
  const body = new ReadableStream<Uint8Array>({ start(c) { control = c; } }, { highWaterMark: 0 });
  return { body, control };
}
const tick = () => new Promise((resolve) => setTimeout(resolve, 5));

test("an inner body that fails with nothing pulling cleans up at once and fails the response", async () => {
  const { body, control } = inner();
  let done = 0;
  const outer = whenBodyEnds(body, () => { done++; });
  const reader = outer.getReader();
  control.enqueue(new TextEncoder().encode("event: ready\n\n"));
  await reader.read();
  control.error(new Error("live_stalled")); // the stall stop, with no further pull
  await tick();
  expect(done).toBe(1);
  await expect(reader.read()).rejects.toThrow("live_stalled");
  await reader.cancel().catch(() => {});
  expect(done).toBe(1);
});

test("an inner body that fails while a pull waits cleans up exactly once", async () => {
  const { body, control } = inner();
  let done = 0;
  const reader = whenBodyEnds(body, () => { done++; }).getReader();
  const waiting = reader.read();
  control.error(new Error("live_stalled"));
  await expect(waiting).rejects.toThrow("live_stalled");
  await tick();
  expect(done).toBe(1);
});

test("a normal end and a client leaving each clean up exactly once", async () => {
  const a = inner();
  let doneA = 0;
  const ra = whenBodyEnds(a.body, () => { doneA++; }).getReader();
  const read = ra.read();
  a.control.close();
  expect((await read).done).toBe(true);
  await tick();
  expect(doneA).toBe(1);

  const b = inner();
  let doneB = 0;
  const rb = whenBodyEnds(b.body, () => { doneB++; }).getReader();
  await rb.cancel("gone");
  await tick();
  expect(doneB).toBe(1);
});
