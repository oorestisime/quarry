<p align="center">
  <img src="https://raw.githubusercontent.com/oorestisime/quarry/main/.github/assets/logo.png" width="92" alt="Quarry logo" />
</p>

<h1 align="center">Quarry</h1>

<p align="center">
  <strong>A type-safe ClickHouse query builder for TypeScript.</strong><br />
  Use your existing <code>@clickhouse/client</code>. Infer result types from your query.
</p>

<p align="center">
  <a href="https://ch-quarry.vercel.app/playground">Playground</a> ·
  <a href="https://ch-quarry.vercel.app/docs/guides/getting-started">Quickstart</a> ·
  <a href="https://ch-quarry.vercel.app/docs">Docs</a> ·
  <a href="https://www.npmjs.com/package/quarry">npm</a>
</p>

```ts
// Latest event per user
const rows = await db.selectFrom("events")
  .prewhere("tenant_id", "=", tenantId)
  .select("user_id", "event_type", "created_at")
  .orderBy("user_id")
  .orderBy("created_at", "desc")
  .orderBy("event_type")
  .limitBy(1, "user_id")
  .execute();
// { user_id: string; event_type: string; created_at: string }[]
```

Remove `event_type` from the selection and TypeScript flags `row.event_type`.
Use `.toSQL()` in place of `.execute()` to inspect the SQL and bound parameters.

## Get started

```sh
npm install quarry @clickhouse/client
```

[Connect your client](https://ch-quarry.vercel.app/docs/guides/existing-project) and describe your tables in TypeScript or [generate types from ClickHouse](https://ch-quarry.vercel.app/docs/guides/introspection).

ESM · Node.js 22+ · [Compatibility](https://ch-quarry.vercel.app/docs/releases)

[Reuse filters](https://ch-quarry.vercel.app/docs/guides/composition#reusable-predicates) · [Check SQL](https://ch-quarry.vercel.app/#check) · [Examples](https://ch-quarry.vercel.app/docs/recipes) · [Contributing](https://github.com/oorestisime/quarry/blob/main/CONTRIBUTING.md)
