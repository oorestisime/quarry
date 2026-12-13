# @oorestisime/quarry-cli

Offline ClickHouse query checks and Quarry DB type introspection.

CLI 0.11.0 requires Node 22 or newer. Its generated `Generated` and
`GeneratedAlways` metadata requires `quarry` 0.10.0 or newer in your application.

## Check SQL

```bash
npm install --save-dev @oorestisime/quarry-cli@0.11.0
echo "SELECT count(status = 'active') FROM users" | npx quarry check -
npx quarry introspect --database analytics --out db.ts --schema quarry.schema.json
npx quarry check queries/ --schema quarry.schema.json --join-use-nulls 0 --advice
npx quarry check --json query.sql
```

The first example warns that `count` includes false results. Use `countIf`
to count matches. Check SELECT files or directories without a connection.
Supply an introspected snapshot or current `CREATE TABLE` statements via
`--ddl tables.sql` for schema checks. Only introspection connects to ClickHouse.
Exit codes: `0`
for no warnings, `1` for warnings, `2` for invalid input or unchecked files.
`--advice` includes suggestions without failing CI. See `quarry check --help`
for settings.

## Generate types

```bash
npx @oorestisime/quarry-cli introspect \
  --url http://localhost:8123 \
  --database analytics \
  --out db.ts
```

The generated file exports plain TypeScript `Tables`, `Views`, and `DB` types.

## Docs

- Diagnostics: https://ch-quarry.vercel.app/docs/guides/diagnostics
- Introspection: https://ch-quarry.vercel.app/docs/guides/introspection
- Main package: https://www.npmjs.com/package/quarry
