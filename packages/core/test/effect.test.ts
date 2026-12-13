import { getEventListeners } from "node:events";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { createClickHouseDB, type ClickHouseInsertResult } from "../src";
import * as Quarry from "../src/effect";

const db = createClickHouseDB<{ users: { id: number; name: string | null } }>();
const users = db.selectFrom("users").select("name").where("id", "=", 42);
const insert = db.insertInto("users").values([{ id: 7, name: null }]);
type Row = { name: string | null };

describe("quarry/effect", () => {
  it("is lazy, reuses Quarry's bindings and preserves projection types", async () => {
    const query = vi.fn().mockResolvedValue({ json: async () => [{ name: null }] });
    const effect = Quarry.execute(users, {
      client: { query },
      queryId: "read-42",
      clickhouse_settings: { max_threads: 2 },
    });
    expectTypeOf(effect).toEqualTypeOf<Effect.Effect<Row[], Quarry.QuarryError>>();
    expect(query).not.toHaveBeenCalled();
    await expect(Effect.runPromise(effect)).resolves.toEqual([{ name: null }]);
    await Effect.runPromise(effect);
    expect(query).toHaveBeenCalledTimes(2);
    expect(query.mock.calls[0][0]).toMatchObject({
      query_id: "read-42",
      query_params: { p0: 42 },
      format: "JSONEachRow",
      clickhouse_settings: { max_threads: 2, output_format_json_quote_64bit_integers: 1 },
    });
  });

  it("distinguishes an empty first row from failure", async () => {
    const client = { query: vi.fn().mockResolvedValue({ json: async () => [] }) };
    const first = Quarry.executeTakeFirst(users, { client });
    expectTypeOf(first).toEqualTypeOf<Effect.Effect<Row | undefined, Quarry.QuarryError>>();
    await expect(Effect.runPromise(first)).resolves.toBeUndefined();
    const required = Quarry.executeTakeFirstOrThrow(users, { client });
    expectTypeOf(required).toEqualTypeOf<Effect.Effect<Row, Quarry.QuarryError>>();
    const error = await Effect.runPromise(Effect.flip(required));
    expect(error).toBeInstanceOf(Quarry.QuarryError);
    expect(error).toMatchObject({
      operation: "executeTakeFirstOrThrow",
      cause: new Error("Query returned no rows."),
    });
  });

  it("retains the driver's error and doesn't retry writes", async () => {
    const cause = Object.assign(new Error("lost connection"), { code: "ECONNRESET" });
    const client = { query: vi.fn(), insert: vi.fn().mockRejectedValue(cause) };
    const write = Quarry.execute(insert, { client });
    expectTypeOf(write).toEqualTypeOf<Effect.Effect<ClickHouseInsertResult, Quarry.QuarryError>>();
    const recovered = write.pipe(Effect.catchTag("QuarryError", (e) => Effect.succeed(e.cause)));
    await expect(Effect.runPromise(recovered)).resolves.toBe(cause);
    expect(client.insert).toHaveBeenCalledTimes(1);
  });

  it("does not start a write or a stream with a cancelled signal", async () => {
    const cause = new Error("cancelled");
    const client = { query: vi.fn(), insert: vi.fn() };
    const options = { client, abortSignal: AbortSignal.abort(cause) };
    const write = await Effect.runPromise(Effect.flip(Quarry.execute(insert, options)));
    const read = await Effect.runPromise(
      Effect.flip(Stream.runDrain(Quarry.stream(users, options))),
    );
    expect(write.cause).toBe(cause);
    expect(read.cause).toBe(cause);
    expect(client.insert).not.toHaveBeenCalled();
    expect(client.query).not.toHaveBeenCalled();
  });

  it("propagates external cancellation to an in-flight request as a typed failure", async () => {
    const caller = new AbortController();
    const cause = new Error("cancelled");
    const query = vi.fn().mockImplementation(
      ({ abort_signal }) =>
        new Promise((_, reject) => {
          abort_signal.addEventListener("abort", () => reject(abort_signal.reason), { once: true });
          caller.abort(cause);
        }),
    );
    const read = Quarry.execute(users, { client: { query }, abortSignal: caller.signal });
    const error = await Effect.runPromise(Effect.flip(read));
    expect(error.cause).toBe(cause);
  });

  it("releases a shared shutdown signal after success, failure and stream completion", async () => {
    const { signal } = new AbortController();
    const options = { abortSignal: signal };
    const task = Quarry.execute(
      {
        execute: async () => {
          expect(getEventListeners(signal, "abort")).toHaveLength(1);
          return [];
        },
      },
      options,
    );
    for (let i = 0; i < 50; i++) await Effect.runPromise(task);
    await Effect.runPromise(Effect.flip(Quarry.execute(users, options)));
    await Effect.runPromise(Effect.flip(Stream.runDrain(Quarry.stream(users, options))));
    const client = {
      query: vi.fn().mockResolvedValue({
        async *stream() {
          yield [{ json: () => ({ name: "Ada" }) }];
        },
      }),
    };
    const rows = Quarry.stream(users, { ...options, client });
    await Effect.runPromise(Stream.runDrain(rows));
    await Effect.runPromise(Stream.runDrain(Stream.take(rows, 1)));
    expect(getEventListeners(signal, "abort")).toHaveLength(0);
  });

  it.each(["execute", "stream"])(
    "interrupts a pending %s without aborting the caller's signal",
    async (mode) => {
      const caller = new AbortController();
      let started!: (signal: AbortSignal) => void;
      const request = new Promise<AbortSignal>((resolve) => {
        started = resolve;
      });
      const query = vi.fn().mockImplementation(({ abort_signal }) => {
        started(abort_signal);
        return new Promise((_, reject) =>
          abort_signal.addEventListener("abort", () => reject(abort_signal.reason), { once: true }),
        );
      });
      const options = { client: { query }, abortSignal: caller.signal };
      const task =
        mode === "execute"
          ? Effect.asVoid(Quarry.execute(users, options))
          : Stream.runDrain(Quarry.stream(users, options));
      const fiber = Effect.runFork(task);
      const signal = await request;
      await Effect.runPromise(Fiber.interrupt(fiber));
      expect(signal.aborted).toBe(true);
      expect(caller.signal.aborted).toBe(false);
      expect(getEventListeners(caller.signal, "abort")).toHaveLength(0);
      expect(Exit.hasInterrupts(await Effect.runPromise(Fiber.await(fiber)))).toBe(true);
    },
  );

  it("opens a new iterator per run, closes early and maps mid-stream failures", async () => {
    const cause = new Error("bad row");
    const closed = vi.fn();
    const query = vi.fn().mockResolvedValue({
      async *stream() {
        try {
          yield [{ json: () => ({ name: "Ada" }) }];
          throw cause;
        } finally {
          closed();
        }
      },
    });
    const rows = Quarry.stream(users, { client: { query } });
    expectTypeOf(rows).toEqualTypeOf<Stream.Stream<Row, Quarry.QuarryError>>();
    expect(query).not.toHaveBeenCalled();
    expect(await Effect.runPromise(Stream.runCollect(Stream.take(rows, 1)))).toEqual([
      { name: "Ada" },
    ]);
    expect(closed).toHaveBeenCalledTimes(1);
    const error = await Effect.runPromise(Effect.flip(Stream.runDrain(rows)));
    expect(error.operation).toBe("stream");
    expect(error.cause).toBe(cause);
    expect(closed).toHaveBeenCalledTimes(2);
    expect(query).toHaveBeenCalledTimes(2);
  });
});
