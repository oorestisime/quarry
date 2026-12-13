<p align="center">
  <img src="https://raw.githubusercontent.com/oorestisime/quarry/main/.github/assets/logo.png" width="92" alt="Quarry logo" />
</p>

<h1 align="center">Quarry</h1>

<p align="center">
  Check existing ClickHouse SQL for silent mistakes.<br />
  Build typed queries in TypeScript with your own <code>@clickhouse/client</code>.
</p>

<p align="center">
  <a href="https://ch-quarry.vercel.app/#check"><strong>Try the SQL checker</strong></a>
  ·
  <a href="https://ch-quarry.vercel.app/playground"><strong>Try the builder</strong></a>
  ·
  <a href="https://ch-quarry.vercel.app/docs"><strong>Documentation</strong></a>
  ·
  <a href="https://www.npmjs.com/package/quarry">npm</a>
</p>

## The query runs. Is the count right?

Tenant 1 has two signups and two purchases in the
[sample data](https://github.com/oorestisime/quarry/blob/main/examples/analytics-api/seed.sql).
This query reports **four purchases**:

```sql
SELECT count(event_type = 'purchase')
FROM events
WHERE tenant_id = 1
```

```text
1:8 warning count-predicate: count(predicate) counts false as well as true.
Use countIf(predicate) to count matches.
```

Change `count` to `countIf` and the result is **two**. [Try the fix in your browser](https://ch-quarry.vercel.app/#check)
or paste your own `SELECT`. The checker reads SQL without executing it.

## Check existing SQL

**Source preview.** The checker, schema snapshots, Oxlint rule and Effect bindings
are on `main`, ahead of the published 0.10.0 packages. You can use the checker
without adopting the TypeScript builder. With Node 22 or 24 and pnpm 10:

```bash
git clone --depth 1 https://github.com/oorestisime/quarry.git
cd quarry
pnpm install --frozen-lockfile
pnpm build:cli
echo "SELECT count(event_type = 'purchase') FROM events" | node packages/cli/dist/index.mjs check -
```

That example exits 1 because it found a warning. To check a directory in CI
or give a coding agent precise feedback, run:

```bash
node packages/cli/dist/index.mjs check path/to/queries/ --json
```

The JSON groups findings by file, with a line, column, rule, suggested fix and ClickHouse reference.
Exit **0** means no warnings for the supported patterns, **1** means warnings,
and **2** means an input could not be checked. `--advice` adds suggestions
that depend on intent. Keep fixture tests for business rules, such as which
tenants should appear in a report.

Some checks need more context. With `join_use_nulls=0`, an unmatched `UInt32`
on the right of a `LEFT JOIN` becomes `0`, so `WHERE u.id IS NULL` misses it.
Supply a [schema snapshot or DDL and the join setting](https://ch-quarry.vercel.app/docs/guides/diagnostics#find-events-with-no-matching-user)
to detect that mistake offline. Use `quarry/diagnostics` to check builders
with their actual settings and bound parameters.

## Build the same count in TypeScript

```bash
npm install quarry @clickhouse/client
```

This example runs against the [quickstart database](https://ch-quarry.vercel.app/docs/guides/getting-started).
Describe the columns you need or [generate types from ClickHouse](https://ch-quarry.vercel.app/docs/guides/introspection).

```ts
import { createClient } from "@clickhouse/client";
import { createClickHouseDB } from "quarry";

interface DB {
  events: { tenant_id: number; event_type: string };
}

const client = createClient({
  url: "http://localhost:8123",
  database: "analytics",
  username: "quarry",
  password: "quarry",
});
const db = createClickHouseDB<DB>({ client });

const query = db.selectFrom("events")
  .where("tenant_id", "=", 1)
  .selectExpr(eb => [
    eb.fn.countIf(
      eb.cmp("event_type", "=", "purchase")
    ).as("purchases"),
  ]);

try {
  console.log(query.toSQL()); // SQL and parameters, without executing
  const rows = await query.execute();
  console.log(rows); // [{ purchases: "2" }]
} finally {
  await client.close();
}
```

TypeScript infers `{ purchases: string }[]`. Rename the alias and the code
reading `row.purchases` stops compiling. The string preserves the precision of
ClickHouse's `UInt64` count. Quarry binds `"purchase"` and `1` separately from
the SQL as `{p0:String}` and `{p1:Int64}`.

Builders are immutable. Keep the result of `query.where(...)` or the filter
never reaches ClickHouse. The [Oxlint rule](https://ch-quarry.vercel.app/docs/guides/oxlint)
catches discarded changes at the call site.

## Use it in an application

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
