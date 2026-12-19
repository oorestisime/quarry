<p align="center">
  <img src="https://raw.githubusercontent.com/oorestisime/quarry/main/.github/assets/logo.png" width="92" alt="Quarry logo" />
</p>

<h1 align="center">Quarry</h1>

<p align="center">
  <strong>A ClickHouse-native query builder for TypeScript.</strong><br />
  Compose queries, infer result types and keep your own <code>@clickhouse/client</code>.
</p>

<p align="center">
  <a href="https://ch-quarry.vercel.app/playground"><strong>Try the builder</strong></a>
  ·
  <a href="https://ch-quarry.vercel.app/docs/guides/getting-started"><strong>Run the quickstart</strong></a>
  ·
  <a href="https://ch-quarry.vercel.app/docs"><strong>Documentation</strong></a>
  ·
  <a href="https://ch-quarry.vercel.app/#check">Check SQL</a>
  ·
  <a href="https://www.npmjs.com/package/quarry">npm</a>
</p>

## Two purchases. How many buyers?

Use `PREWHERE` to scope a report to one tenant. Count purchases and distinct
buyers in one query, then use both fields without declaring a result interface.

```bash
npm install quarry @clickhouse/client
```

This example runs against the [quickstart database](https://ch-quarry.vercel.app/docs/guides/getting-started).
Describe the columns you need or [generate types from ClickHouse](https://ch-quarry.vercel.app/docs/guides/introspection).

```ts
import { createClient } from "@clickhouse/client";
import { createClickHouseDB, type ClickHouseUInt64 } from "quarry";

interface DB {
  events: { tenant_id: number; event_type: string; user_id: ClickHouseUInt64 };
}

const client = createClient({
  url: "http://localhost:8123",
  database: "analytics",
  username: "quarry",
  password: "quarry",
});
const db = createClickHouseDB<DB>({ client });

const query = db.selectFrom("events")
  .prewhere("tenant_id", "=", 1)
  .where("event_type", "=", "purchase")
  .selectExpr(eb => [
    eb.fn.count().as("purchases"),
    eb.fn.uniqExact("user_id").as("buyers"),
  ]);

try {
  console.log(query.toSQL()); // SQL and parameters, without executing
  const rows = await query.execute();
  console.log(rows); // [{ purchases: "2", buyers: "1" }]
} finally {
  await client.close();
}
```

TypeScript infers `{ purchases: string; buyers: string }[]`. Rename the alias
`buyers` to `customers` and code that still reads `row.buyers` stops compiling.
Quarry requests quoted `UInt64` values to preserve precision.

`toSQL()` returns SQL like this and the separate values `{ p0: 1, p1: "purchase" }`:

```sql
SELECT count() AS purchases, uniqExact(user_id) AS buyers
FROM events
PREWHERE tenant_id = {p0:Int64}
WHERE event_type = {p1:String}
```

Builders are immutable. Keep the result of `query.where(...)` or the filter
never reaches ClickHouse. The [Oxlint rule](https://ch-quarry.vercel.app/docs/guides/oxlint)
catches discarded changes at the call site.

## Check existing SQL

The optional checker also works on handwritten SQL. In the
[sample data](https://github.com/oorestisime/quarry/blob/main/examples/analytics-api/seed.sql),
tenant 1 has two signups and two purchases. `count(event_type = 'purchase')`
counts both true and false, reporting **four** purchases. Use `countIf` to count
only matches. [Try the fix in your browser](https://ch-quarry.vercel.app/#check).

With Node 22 or 24, check a single query or a directory without a connection:

```bash
echo "SELECT count(event_type = 'purchase') FROM events WHERE tenant_id = 1" | npx --yes @oorestisime/quarry-cli@0.12.0 check -
npx --yes @oorestisime/quarry-cli@0.12.0 check path/to/queries/ --json
```

Exit **0** means no warnings for supported patterns, **1** means warnings and
**2** means an input could not be checked. Add a [schema snapshot or DDL and
settings](https://ch-quarry.vercel.app/docs/guides/diagnostics) to check join
defaults. For builders, install `@clickhouse/parser@0.3.0` and import
`quarry/diagnostics` to check the query with its settings and bound parameters.

## Use it in an application

- [Reuse a predicate](https://ch-quarry.vercel.app/docs/guides/composition#reusable-predicates) to filter orders and count purchases with the same condition.
- [Select reminder candidates](https://ch-quarry.vercel.app/docs/recipes/reminder-candidates) with `countIf` and `HAVING`, including the users who should stay out.
- [Backfill a time window](https://ch-quarry.vercel.app/docs/recipes/backfill-window) with adjacent batches and streaming.
- [Build an analytics endpoint](https://github.com/oorestisime/quarry/tree/main/examples/analytics-api) with optional filters, cancellation and inferred rows.
- [Run with Effect](https://ch-quarry.vercel.app/docs/guides/effect) for typed errors and interruptible queries.
- [Compare approaches](https://ch-quarry.vercel.app/docs/concepts/choosing-quarry) on the same endpoint, or [bring a real query](https://github.com/oorestisime/quarry/issues/new?template=query.yml).

## Scope and compatibility

Quarry targets ClickHouse. The [builder](https://ch-quarry.vercel.app/docs/reference)
supports SELECTs and inserts, including `INSERT INTO … SELECT`, `PREWHERE`,
`FINAL`, `ARRAY JOIN`, `LIMIT BY`, CTEs, dictionaries, totals and streams.
See [supported syntax and limitations](https://ch-quarry.vercel.app/docs/concepts/clickhouse-quirks)
and [runtime semantics](https://ch-quarry.vercel.app/docs/concepts/runtime-semantics)
for join defaults, nulls and JSON settings.

ESM · Node 22/24 · TypeScript 5.9, 6 or 7 with NodeNext or Bundler resolution.
CI runs integration tests against ClickHouse 24.8 and 25.8. Before 1.0, minor
releases may change the API. The package moved from `@oorestisime/quarry` to
`quarry` in 0.9.0. See [versions and upgrading](https://ch-quarry.vercel.app/docs/releases).

[Changelog](https://github.com/oorestisime/quarry/blob/main/CHANGELOG.md)
· [Roadmap](https://ch-quarry.vercel.app/docs/roadmap)
· [Contributing](https://github.com/oorestisime/quarry/blob/main/CONTRIBUTING.md)
