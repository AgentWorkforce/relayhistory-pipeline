/**
 * T211/T1136 source-contract fixtures for generation-isolated hosted reads.
 *
 * This is deliberately an in-memory lifecycle model, not a production reader.
 * It fixes the required interleavings before the registry, ClickHouse schema,
 * or reader implementation is selected. Synthetic logical keys only.
 */
import { expect, test } from "bun:test";
import { createHash } from "node:crypto";

type Runtime = "worker" | "lambda";

interface Generation {
  id: string;
  incarnation: number;
  publishedAt: number;
  count: number;
  digest: string;
  draining: boolean;
  collected: boolean;
}

interface ReadPin {
  id: string;
  token: number;
  incarnation: number;
  generations: Set<string>;
  active: boolean;
}

interface PageCursor {
  pinId: string;
  token: number;
  incarnation: number;
  generation: string;
  offset: number;
}

interface Page {
  keys: string[];
  cursor: PageCursor | null;
}

interface ReadHooks {
  afterCandidates?(): void;
  afterNewest?(): void;
}

const digest = (keys: readonly string[]) =>
  createHash("sha256").update([...keys].sort().join("\u0000")).digest("hex");

/**
 * Minimal executable form of the revised contract:
 *
 * - PG authority is represented by publicationSeq/incarnation/currentGeneration;
 * - one serving replica has a contiguous certificate plus locally visible rows;
 * - a token pin protects every generation visible at that publication token;
 * - erase/reset changes the incarnation and invalidates old pins/finalizers.
 */
class ProjectionLifecycleFixture {
  publicationSeq = 0;
  incarnation = 1;
  currentGeneration: string | null = null;
  replicaCertifiedThrough = 0;
  erased = false;
  candidateReads = 0;
  newestReads = 0;
  private generationSerial = 0;
  private pinSerial = 0;
  private finalizerSerial = 0;
  private readonly generations = new Map<string, Generation>();
  private readonly replicaRows = new Map<string, string[]>();
  private readonly pins = new Map<string, ReadPin>();
  private readonly finalizers = new Map<string, { incarnation: number; generation: string }>();

  publish(keys: string[]): string {
    this.erased = false;
    const id = `g-${this.incarnation}-${++this.generationSerial}`;
    this.publicationSeq++;
    this.generations.set(id, {
      id,
      incarnation: this.incarnation,
      publishedAt: this.publicationSeq,
      count: keys.length,
      digest: digest(keys),
      draining: false,
      collected: false,
    });
    this.currentGeneration = id;
    return id;
  }

  /** A replica-local verifier owns this certificate; the publisher cannot assert it. */
  exposeOnReplica(generation: string, keys: string[], certifyThrough = this.publicationSeq): void {
    this.replicaRows.set(generation, [...keys].sort());
    this.replicaCertifiedThrough = certifyThrough;
  }

  startFinalizer(generation = this.currentGeneration!): string {
    const id = `f-${++this.finalizerSerial}`;
    this.finalizers.set(id, { incarnation: this.incarnation, generation });
    return id;
  }

  finishFinalizer(id: string): boolean {
    const held = this.finalizers.get(id);
    return Boolean(
      held &&
        held.incarnation === this.incarnation &&
        held.generation === this.currentGeneration,
    );
  }

  /** Reset publishes a higher-incarnation tombstone and preempts read pins. */
  reset(): void {
    this.erased = false;
    this.incarnation++;
    this.publicationSeq++;
    this.currentGeneration = null;
    for (const pin of this.pins.values()) pin.active = false;
    for (const generation of this.generations.values()) generation.draining = true;
  }

  /** Erase has the same incarnation fence as reset and additionally wins every read. */
  erase(): void {
    this.reset();
    this.erased = true;
  }

  /** Recreation never reuses the reset/erase incarnation. */
  recreate(keys: string[]): string {
    this.incarnation++;
    this.erased = false;
    return this.publish(keys);
  }

  markDraining(generation: string): void {
    this.generations.get(generation)!.draining = true;
  }

  collect(generation: string): boolean {
    const held = this.generations.get(generation)!;
    if (!held.draining) return false;
    const pinned = [...this.pins.values()].some(
      (pin) => pin.active && pin.token >= held.publishedAt,
    );
    if (pinned) return false;
    held.collected = true;
    this.replicaRows.delete(generation);
    return true;
  }

  readFirst(runtime: Runtime, limit: number, hooks?: ReadHooks): Page {
    void runtime; // Both bindings execute this same admission contract.
    if (this.erased) throw new Error("projection_erased");
    const generation = this.currentGeneration;
    if (!generation) throw new Error("projection_tombstoned");
    const token = this.publicationSeq;
    const pin = this.beginPin(token);
    try {
      this.assertReplicaComplete(generation, token);
      return this.page(pin, generation, 0, limit, hooks);
    } catch (error) {
      pin.active = false;
      throw error;
    }
  }

  readNext(cursor: PageCursor, limit: number, hooks?: ReadHooks): Page {
    const pin = this.pins.get(cursor.pinId);
    if (this.erased) throw new Error("projection_erased");
    if (cursor.incarnation !== this.incarnation) throw new Error("projection_epoch_changed");
    if (!pin?.active || pin.token !== cursor.token) throw new Error("projection_pin_expired");
    this.assertReplicaComplete(cursor.generation, cursor.token);
    return this.page(pin, cursor.generation, cursor.offset, limit, hooks);
  }

  private beginPin(token: number): ReadPin {
    const pin: ReadPin = {
      id: `p-${++this.pinSerial}`,
      token,
      incarnation: this.incarnation,
      generations: new Set(),
      active: true,
    };
    this.pins.set(pin.id, pin);
    return pin;
  }

  private assertReplicaComplete(generationId: string, token: number): void {
    const generation = this.generations.get(generationId);
    const rows = this.replicaRows.get(generationId);
    if (
      !generation ||
      generation.collected ||
      generation.incarnation !== this.incarnation ||
      this.replicaCertifiedThrough < token ||
      !rows ||
      rows.length !== generation.count ||
      digest(rows) !== generation.digest
    ) {
      throw new Error("projection_replica_incomplete");
    }
  }

  private page(
    pin: ReadPin,
    generationId: string,
    offset: number,
    limit: number,
    hooks?: ReadHooks,
  ): Page {
    const generation = this.generations.get(generationId)!;
    if (generation.collected) throw new Error("projection_generation_missing");
    pin.generations.add(generationId);
    this.candidateReads++;
    const candidates = this.replicaRows.get(generationId)!.slice(offset, offset + limit);
    hooks?.afterCandidates?.();
    if (this.erased) throw new Error("projection_erased");
    if (!pin.active || pin.incarnation !== this.incarnation) throw new Error("projection_epoch_changed");
    if (generation.collected) throw new Error("projection_generation_missing");
    this.newestReads++;
    hooks?.afterNewest?.();
    if (this.erased) throw new Error("projection_erased");
    if (!pin.active || pin.incarnation !== this.incarnation) throw new Error("projection_epoch_changed");
    const nextOffset = offset + candidates.length;
    if (nextOffset >= generation.count) {
      pin.active = false;
      return { keys: candidates, cursor: null };
    }
    return {
      keys: candidates,
      cursor: {
        pinId: pin.id,
        token: pin.token,
        incarnation: pin.incarnation,
        generation: generationId,
        offset: nextOffset,
      },
    };
  }
}

for (const runtime of ["worker", "lambda"] as const) {
  test(`${runtime}: replica admission precedes candidate selection for empty and subset pages`, () => {
    const empty = new ProjectionLifecycleFixture();
    const emptyGeneration = empty.publish([]);
    expect(() => empty.readFirst(runtime, 10)).toThrow("projection_replica_incomplete");
    expect(empty.candidateReads).toBe(0);
    empty.exposeOnReplica(emptyGeneration, []);
    expect(empty.readFirst(runtime, 10)).toEqual({ keys: [], cursor: null });
    expect(empty.candidateReads).toBe(1);

    const subset = new ProjectionLifecycleFixture();
    const generation = subset.publish(["a", "b", "c"]);
    // Even a claimed contiguous watermark cannot authorize a locally incomplete generation.
    subset.exposeOnReplica(generation, ["a", "b"]);
    expect(() => subset.readFirst(runtime, 10)).toThrow("projection_replica_incomplete");
    expect(subset.candidateReads).toBe(0);
    subset.exposeOnReplica(generation, ["a", "b", "c"]);
    expect(subset.readFirst(runtime, 10)).toEqual({ keys: ["a", "b", "c"], cursor: null });
  });

  test(`${runtime}: a read pin drains only after candidate, newest, and pagination finish`, () => {
    const f = new ProjectionLifecycleFixture();
    const generation = f.publish(["a", "b", "c"]);
    f.exposeOnReplica(generation, ["a", "b", "c"]);
    let collectedBetweenCandidateAndNewest = true;
    const first = f.readFirst(runtime, 2, {
      afterCandidates: () => {
        f.markDraining(generation);
        collectedBetweenCandidateAndNewest = f.collect(generation);
      },
    });
    expect(collectedBetweenCandidateAndNewest).toBe(false);
    expect(first.keys).toEqual(["a", "b"]);
    expect(first.cursor).not.toBeNull();

    let collectedOnContinuation = true;
    const last = f.readNext(first.cursor!, 2, {
      afterCandidates: () => {
        collectedOnContinuation = f.collect(generation);
      },
    });
    expect(collectedOnContinuation).toBe(false);
    expect(last).toEqual({ keys: ["c"], cursor: null });
    expect({ candidateReads: f.candidateReads, newestReads: f.newestReads }).toEqual({
      candidateReads: 2,
      newestReads: 2,
    });
    expect(f.collect(generation)).toBe(true);
    expect(() => f.readNext(first.cursor!, 2)).toThrow("projection_pin_expired");
  });

  test(`${runtime}: reset and recreation fence stale cursors and finalizers`, () => {
    const f = new ProjectionLifecycleFixture();
    const oldGeneration = f.publish(["old-a", "old-b"]);
    f.exposeOnReplica(oldGeneration, ["old-a", "old-b"]);
    const finalizer = f.startFinalizer(oldGeneration);
    const oldPage = f.readFirst(runtime, 1);
    expect(oldPage.keys).toEqual(["old-a"]);

    f.reset();
    expect(f.finishFinalizer(finalizer)).toBe(false);
    expect(() => f.readNext(oldPage.cursor!, 1)).toThrow("projection_epoch_changed");

    const newGeneration = f.recreate(["new"]);
    f.exposeOnReplica(newGeneration, ["new"]);
    expect(f.finishFinalizer(finalizer)).toBe(false);
    expect(f.readFirst(runtime, 10)).toEqual({ keys: ["new"], cursor: null });
    f.markDraining(oldGeneration);
    expect(f.collect(oldGeneration)).toBe(true);
  });

  test(`${runtime}: erase preempts a pin and a finalizer before a response can serve`, () => {
    const beforeNewest = new ProjectionLifecycleFixture();
    const generation = beforeNewest.publish(["private"]);
    beforeNewest.exposeOnReplica(generation, ["private"]);
    expect(() =>
      beforeNewest.readFirst(runtime, 1, { afterCandidates: () => beforeNewest.erase() }),
    ).toThrow("projection_erased");
    expect(beforeNewest.newestReads).toBe(0);

    const beforeResponse = new ProjectionLifecycleFixture();
    const selected = beforeResponse.publish(["private"]);
    beforeResponse.exposeOnReplica(selected, ["private"]);
    const finalizer = beforeResponse.startFinalizer(selected);
    expect(() =>
      beforeResponse.readFirst(runtime, 1, { afterNewest: () => beforeResponse.erase() }),
    ).toThrow("projection_erased");
    expect(beforeResponse.newestReads).toBe(1);
    expect(beforeResponse.finishFinalizer(finalizer)).toBe(false);
    expect(() => beforeResponse.readFirst(runtime, 1)).toThrow("projection_erased");
  });
}
