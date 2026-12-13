<p align="center">
  <img src="https://raw.githubusercontent.com/oorestisime/quarry/main/.github/assets/logo.png" width="120" alt="Quarry logo" />
</p>

<h1 align="center">Quarry</h1>

<p align="center">
  <a href="https://www.npmjs.com/package/quarry"><img src="https://img.shields.io/npm/v/quarry" alt="npm version" /></a>
  <a href="https://github.com/oorestisime/quarry/actions/workflows/ci.yml"><img src="https://github.com/oorestisime/quarry/actions/workflows/ci.yml/badge.svg" alt="CI status" /></a>
  <a href="https://ch-quarry.vercel.app"><img src="https://img.shields.io/badge/docs-online-0f172a" alt="docs" /></a>
</p>

<p align="center">
  Type-safe ClickHouse queries for production TypeScript.
</p>

<p align="center">
  Keep <code>@clickhouse/client</code>. Add composable queries, schema-aware results,
  and ClickHouse-native syntax without adopting an ORM or semantic layer.
</p>

<p align="center">
  <a href="https://ch-quarry.vercel.app/docs/guides/getting-started"><strong>Get started</strong></a>
  ·
  <a href="https://ch-quarry.vercel.app/docs/guides/introspection"><strong>Generate DB types</strong></a>
  ·
  <a href="https://ch-quarry.vercel.app/docs/reference"><strong>API reference</strong></a>
  ·
  <a href="https://github.com/oorestisime/quarry/issues/new?template=query.yml"><strong>Bring a real query</strong></a>
</p>

Use Quarry when a ClickHouse query drives an application decision: who gets
a reminder, which records need processing, or what belongs in a report.
When you or a coding agent change a projection, TypeScript checks the code
that consumes it. Keep fixture tests for the business rules.

It stays deliberately close to SQL: queries are immutable, parameters remain
visible, generated SQL is inspectable, and execution still goes through the
official ClickHouse client.

## Try it in five minutes

- [Open the playground](https://ch-quarry.vercel.app/playground) to change filters
  and inspect SQL and parameters without a database.
- [Run the analytics API](https://github.com/oorestisime/quarry/tree/main/examples/analytics-api) for seeded ClickHouse data,
  schema generation, optional filters, cancellation, and inferred result rows.
- [Compare approaches](https://ch-quarry.vercel.app/docs/concepts/choosing-quarry)
  using a real analytics endpoint and explicit tradeoffs.

## When Quarry helps

- **Background jobs** that select [reminder candidates](https://ch-quarry.vercel.app/docs/recipes/reminder-candidates)
  or use the latest event per user to decide what to process.
- **Application-facing analytics APIs** with filters assembled from typed
  request parameters.
- **Product and event analytics** that use `PREWHERE`, `FINAL`, arrays,
  dictionaries, percentiles, and ClickHouse aggregate combinators.
- **Scheduled aggregation and data jobs** that should share query logic with
  the application instead of duplicating SQL strings.
- **ClickHouse-to-ClickHouse transformations** using typed
  `INSERT INTO ... SELECT` without moving rows through the application.
- **Large TypeScript codebases** where schema changes should surface as type
  errors rather than production query failures.

Quarry is not a dashboard framework, semantic layer, migration system, or
multi-database ORM. It focuses on one boundary: composing and executing
ClickHouse queries safely from TypeScript.

## Check existing SQL (source preview)

From a checkout with dependencies installed, try a query that runs but
counts both true and false:

```bash
pnpm build:cli
echo "SELECT count(status = 'active') FROM users" | node packages/cli/dist/index.mjs check -
```

Quarry suggests `countIf(status = 'active')`. The offline checker also accepts
SQL files and directories. Add `--schema quarry.schema.json` to `quarry introspect`
and `quarry check` to reuse physical schema metadata offline, or pass `--ddl tables.sql`.
The [diagnostics guide](https://github.com/oorestisime/quarry/blob/main/docs/content/docs/guides/diagnostics.mdx)
shows how to check a builder with its actual join settings and bindings.

## Install

```bash
npm install quarry @clickhouse/client
```

Quarry expects you to bring your own `@clickhouse/client` instance. Define the
database shape as plain TypeScript, or generate a first version from a live
ClickHouse database with the
[introspection CLI](https://ch-quarry.vercel.app/docs/guides/introspection).

Using Effect? The optional [`quarry/effect` bindings](https://ch-quarry.vercel.app/docs/guides/effect)
wrap SELECTs, inserts and row streams with typed errors. Install `effect` (3 or 4)
in your app to use them. The default import works without Effect.

## Quick look

Find users who signed up but never purchased in tenant 1. This uses the
[quickstart database](https://ch-quarry.vercel.app/docs/guides/getting-started).

```ts
import { createClient } from "@clickhouse/client";
import { createClickHouseDB, param, type ClickHouseUInt64 } from "quarry";

interface DB {
  events: {
    tenant_id: number;
    user_id: ClickHouseUInt64;
    event_type: string;
  };
}

const client = createClient({
  url: "http://localhost:8123",
  database: "analytics",
  username: "quarry",
  password: "quarry",
});
const db = createClickHouseDB<DB>({ client });

const query = db
  .selectFrom("events")
  .prewhere("tenant_id", "=", 1)
  .selectExpr((eb) => [
    "user_id",
    eb.fn.countIf(eb.cmp("event_type", "=", "signup")).as("signups"),
    eb.fn.countIf(eb.cmp("event_type", "=", "purchase")).as("purchases"),
  ])
  .groupBy("user_id")
  .having("signups", ">", param(0, "UInt64"))
  .having("purchases", "=", param(0, "UInt64"))
  .orderBy("user_id");

try {
  console.log(query.toSQL());
  const rows = await query.execute();
  console.log(rows.map((row) => row.user_id)); // ["1002"]
} finally {
  await client.close();
}
```

The inferred IDs and counts are strings because Quarry explicitly requests
quoted `UInt64` results to preserve precision. User 1001 purchased twice;
user 2001 belongs to another tenant. Neither should receive a reminder.

## Why Quarry

- **ClickHouse-native query composition.** `FINAL`, `PREWHERE`, `SETTINGS`,
  `ARRAY JOIN`, `LIMIT BY`, `GROUP BY WITH TOTALS`, dictionaries,
  `INSERT INTO ... SELECT`, and typed ClickHouse functions are part of the
  builder rather than raw-SQL afterthoughts.
- **Types that follow the query.** Selections, aliases, joins, subqueries,
  array joins, aggregate expressions, and insert columns update the accepted
  inputs and inferred result shape.
- **Runtime-honest database types.** Read, insert, and predicate values can
  differ where ClickHouse and `@clickhouse/client` require it. Wide integers,
  dates, nullable values, dictionaries, and decimals are modeled explicitly.
- **Plain TypeScript schema definitions.** Use interfaces you already own or
  generate them from ClickHouse; Quarry does not require a second schema DSL.
- **Inspectable output.** Every select and insert can be compiled before it is
  executed, including typed ClickHouse placeholders and parameter values.

## Compatibility

Quarry is pre-1.0. Minor releases may change the API with a changelog entry;
patch releases preserve it. The package is ESM and supports Node 22/24 and
TypeScript 5.9, 6, and 7 under NodeNext or Bundler resolution. CI checks consumers
of the packed package and runs integration tests against ClickHouse 24.8 and 25.8
using `@clickhouse/client` 1.18.2.

Queries explicitly preserve JSON serialization settings so UInt64 and other
result types agree with the values received. Use `leftJoinNullable()` for nullable
right-side join results; ordinary `leftJoin()` uses ClickHouse's type defaults.
See [runtime semantics](https://ch-quarry.vercel.app/docs/concepts/runtime-semantics)
for the supported settings and limitations.

## Current scope

- Typed selects and inserts, including `INSERT INTO ... SELECT`
- Joins, nullable left joins, subqueries, CTEs, `UNION ALL`, and multi-condition predicates
- Parameter-aware `sql` fragments, quoted identifiers, and window expressions
- `FINAL`, `PREWHERE`, `ARRAY JOIN`, `GROUP BY WITH TOTALS`, and `LIMIT BY`
- Typed dictionary, array, string, date/time, null, cast, conditional, and
  aggregate helpers
- Buffered execution, first-row helpers, totals-aware execution, retries, and
  streaming
- Schema introspection for tables, views, and dictionaries, including generated insert columns

The complete support matrix, limitations, and ClickHouse-specific behavior are
documented in
[ClickHouse quirks](https://ch-quarry.vercel.app/docs/concepts/clickhouse-quirks).

## Try it on a real query

Quarry's roadmap is meant to grow from production queries rather than a generic
SQL feature checklist. If you use ClickHouse from TypeScript, bring a query that
is difficult to compose, type, or reuse.

[Open an issue](https://github.com/oorestisime/quarry/issues/new?template=query.yml) with the SQL
or a reduced example and describe what changes at runtime. Complex joins,
conditional filters, unusual ClickHouse functions, and queries that expose a
bad type are especially useful. I will help translate it into Quarry and use
anything the builder cannot represent to guide the next improvements.

## Project status

Quarry is pre-1.0. It is ready to evaluate and use in early projects, but minor
releases may still refine the API. Supported behavior is covered by compile,
type, and integration tests against a real ClickHouse instance. Release changes
are documented in the
[changelog](https://github.com/oorestisime/quarry/blob/main/CHANGELOG.md).

## Documentation

- [Getting started](https://ch-quarry.vercel.app/docs/guides/getting-started)
- [Introspection](https://ch-quarry.vercel.app/docs/guides/introspection)
- [Task-oriented guides](https://ch-quarry.vercel.app/docs/guides)
- [API reference](https://ch-quarry.vercel.app/docs/reference)
- [Design and runtime semantics](https://ch-quarry.vercel.app/docs/concepts)
- [Catch discarded query changes with Oxlint](https://ch-quarry.vercel.app/docs/guides/oxlint)
- [Roadmap](https://ch-quarry.vercel.app/docs/roadmap)

The docs source lives in
[`docs/`](https://github.com/oorestisime/quarry/tree/main/docs). To run it locally:

```bash
pnpm install
pnpm --dir docs install
pnpm --dir docs dev
```

## Naming

The npm package name is `quarry`. It moved from `@oorestisime/quarry` in
version `0.9.0`; existing scoped-package users can update to the `0.8.1`
compatibility wrapper before changing their dependency and imports.

## Contributing

See [CONTRIBUTING.md](https://github.com/oorestisime/quarry/blob/main/CONTRIBUTING.md)
for local checks, query regression tests, compiler performance budgets, and release preparation.
