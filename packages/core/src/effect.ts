import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { ClickHouseExecutionOptions } from "./client";
import type { ClickHouseTotalsResult, ExecutableQuery } from "./query/select-query-builder";

type Operation =
  | "execute"
  | "executeTakeFirst"
  | "executeTakeFirstOrThrow"
  | "executeWithTotals"
  | "stream";

/** The original Quarry or driver error is available as `cause`. */
export class QuarryError extends Error {
  readonly _tag = "QuarryError" as const;

  constructor(
    readonly operation: Operation,
    cause: unknown,
  ) {
    super(`Quarry ${operation} failed`, { cause });
    this.name = "QuarryError";
  }
}

function executionOptions(options: ClickHouseExecutionOptions, signal: AbortSignal) {
  const abortSignal = options.abortSignal ? AbortSignal.any([signal, options.abortSignal]) : signal;
  return { ...options, abortSignal };
}

function run<A>(
  operation: Operation,
  options: ClickHouseExecutionOptions,
  call: (options: ClickHouseExecutionOptions) => Promise<A>,
): Effect.Effect<A, QuarryError> {
  return Effect.tryPromise({
    try: (signal) => {
      const opts = executionOptions(options, signal);
      opts.abortSignal.throwIfAborted();
      return call(opts);
    },
    catch: (cause) => new QuarryError(operation, cause),
  });
}

/** Execute a SELECT or INSERT once each time the effect is run. */
export function execute<A>(
  query: { execute(options?: ClickHouseExecutionOptions): Promise<A> },
  options: ClickHouseExecutionOptions = {},
): Effect.Effect<A, QuarryError> {
  return run("execute", options, (opts) => query.execute(opts));
}

export function executeTakeFirst<Row>(
  query: ExecutableQuery<Row>,
  options: ClickHouseExecutionOptions = {},
): Effect.Effect<Row | undefined, QuarryError> {
  return run("executeTakeFirst", options, (opts) => query.executeTakeFirst(opts));
}

export function executeTakeFirstOrThrow<Row>(
  query: ExecutableQuery<Row>,
  options: ClickHouseExecutionOptions = {},
): Effect.Effect<Row, QuarryError> {
  return run("executeTakeFirstOrThrow", options, (opts) => query.executeTakeFirstOrThrow(opts));
}

export function executeWithTotals<Row>(
  query: ExecutableQuery<Row>,
  options: ClickHouseExecutionOptions = {},
): Effect.Effect<ClickHouseTotalsResult<Row>, QuarryError> {
  return run("executeWithTotals", options, (opts) => query.executeWithTotals(opts));
}

/** Each subscription owns a fresh iterator and cancellation signal, never the client. */
export function stream<Row>(
  query: ExecutableQuery<Row>,
  options: ClickHouseExecutionOptions = {},
): Stream.Stream<Row, QuarryError> {
  return Stream.fromAsyncIterable<Row, QuarryError>(
    {
      [Symbol.asyncIterator]() {
        const controller = new AbortController();
        const opts = executionOptions(options, controller.signal);
        let iterator: AsyncIterator<Row> | undefined;
        let pulling = false;
        return {
          async next() {
            opts.abortSignal.throwIfAborted();
            iterator ??= query.stream(opts)[Symbol.asyncIterator]();
            pulling = true;
            try {
              return await iterator.next();
            } finally {
              pulling = false;
            }
          },
          async return() {
            // Async generators queue return() behind next(). Interrupt the
            // request first and don't block a finalizer on an unresponsive driver.
            if (pulling) {
              controller.abort();
              void iterator?.return?.().catch(() => {});
            } else {
              await iterator?.return?.();
            }
            return { done: true, value: undefined };
          },
        };
      },
    },
    (cause) => new QuarryError("stream", cause),
  );
}
