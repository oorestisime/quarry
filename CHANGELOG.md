# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.12.0] - 2026-12-19

### Added

- Define a [reusable condition](https://ch-quarry.vercel.app/docs/guides/composition#reusable-predicates) with `db.predicate()` and use it in both `.where(predicate)` and `eb.fn.countIf(predicate(eb))`. TypeScript checks qualified references, the source alias and row type, and the condition returned by the callback. Each query binds its own parameters.

## [0.11.0] - 2026-12-13

### Added

- Check existing ClickHouse SELECTs offline with `quarry check`. The CLI accepts files, directories and stdin, reports warnings separately from unchecked input, and supports `--json` and opt-in `--advice`. [Try the checker in your browser](https://ch-quarry.vercel.app/#check).
- Generate a reusable physical schema snapshot with `quarry introspect --schema`. Check SQL or typed builders with `createChecker` from `quarry/diagnostics` and the optional `@clickhouse/parser@0.3.0` peer.
- Catch discarded immutable builder changes with the opt-in `quarry/oxlint` plugin.
- Run queries, inserts and streams with typed failures and interruption through `quarry/effect` using Effect 3 or 4.
- Add `position` for literal search and `count(value)` with `quantileExactOrNull` for nullable measurements.
- Add `age` and `toUnixTimestamp64Milli` for completed intervals and millisecond timestamps.
- Add `multiIf`, `tuple`, `splitByChar` and `arrayElement` for classification, composite keys and one-based lookups.

### Fixed

- Preserve literal backslashes in quoted ClickHouse function arguments and settings.
- Reject undeclared CLI flags before introspection can overwrite a schema.
- Bind arrays of integer strings and bigints as exact ClickHouse array text. Plain numeric arrays keep their existing representation.
- Pass range dictionary lookup arguments in ClickHouse order in `dictGetOrDefault`.
- Preserve milliseconds and UTC for inferred JavaScript Date parameters. Compare inferred Date arrays without narrowing timestamp precision.
- Apply the SELECT join policy to INSERT SELECT execution, including inherited client settings and conflicting overrides.
- Generate native `JSON` columns as `Record<string, unknown>`, including parameterized JSON types.
- Allocate distinct generated row interface names when sources collide with schema maps, imported types, or generated suffixes.

### Changed

- Use `quarry` and `@oorestisime/quarry-cli` 0.11.0 together. Generated `Generated` / `GeneratedAlways` types still require core 0.10.0 or newer. The legacy compatibility wrapper stays pinned to 0.9.0. See the [upgrade guide](https://ch-quarry.vercel.app/docs/releases).
- **Type correction:** `sum` and `sumIf` include `null` for nullable inputs. `argMin` and `argMax` also include `null` for nullable ordering keys. Handle a missing result when all contributing values or keys are null.
- Reject out-of-range integer parameters and unsafe JS numbers bound to integers instead of silently wrapping or rounding. For unsigned IDs above the signed 64-bit range, use `param(id, "UInt64")` with a bigint or an exact integer string.
- **Breaking:** Quarry's independent client interface now describes both `JSONEachRow` and `JSON` query results, so totals execution no longer bypasses the client contract. The official client remains compatible; explicitly typed custom query implementations must support both formats. Insert and command methods remain optional, with no new driver or Node type dependencies.
- **Breaking:** expression value and predicate types are now structurally enforced. Invalid helper arguments previously accepted through `eb.ref()` or aliases produce TypeScript errors.
- **Breaking:** cast results preserve nullable input types. `avg`, `avgIf`, and numeric `quantile` return `number | null` because empty results serialize as null. Typed execution requires `output_format_json_quote_denormals = 0`.
- **Breaking:** `eb.and()` and `eb.or()` require nonempty tuples. Empty arrays are rejected by TypeScript and throw immediately for JavaScript callers.

## [0.10.0] - 2026-09-05

### Documentation

- Redesign the documentation pages with dedicated light/dark surfaces, a clearer sidebar and article hierarchy, compact release guidance, labeled code panels, and task cards.
- Reorganize docs around a seeded quickstart, existing-project setup, and five executable recipes; provide versioned 0.10.0 installation and migration guidance throughout the site.
- Share syntax-highlighting themes across homepage, playground, and handbook examples; retain the shared site header on the playground.

### Added

- Parameterized `sql` fragments and quoted `identifier` segments for expressions outside the typed helper API.
- `leftJoinNullable` with nullable right-side result types, positional `unionAll`, and window expressions with ranking functions and `ROWS` frames.
- `abortSignal` execution options, including cancellation during retry backoff.
- `Generated` and `GeneratedAlways` insert types; introspection recognizes `DEFAULT`, `MATERIALIZED`, and `ALIAS` columns.
- A SQL playground, runnable analytics API with ClickHouse seed data and schema generation, comparison and composition guides, and contribution templates.
- Packed-consumer checks for TypeScript 5.9, 6, and 7, ClickHouse 24.8/25.8 CI, declaration maps with packaged sources, and consumer type-performance budgets.
- Fresh-install core/CLI tarball checks that generate schema types, validate them on TS 5.9/6/7, and execute a typed ClickHouse insert/select.

### Changed

- **Breaking:** core and CLI require Node 22 or newer.
- Publish `quarry` and `@oorestisime/quarry-cli` together at 0.10.0. Newly generated `Generated` / `GeneratedAlways` types require core 0.10.0 or newer. The legacy `@oorestisime/quarry@0.8.1` wrapper remains pinned to core 0.9.0.
- Execute `executeTakeFirst()` and `executeTakeFirstOrThrow()` with an overall `LIMIT 1` instead of downloading all matching rows. Preserve explicit `LIMIT 0`, offsets, and the original builder.
- Reduce downstream compiler work for large schemas by validating aliases without expanding every source into a template-literal union, removing redundant source mappings, and avoiding repeated join-scope flattening.
- Generate core declarations with Oxc using `isolatedDeclarations`, retaining classic TypeScript validation and packaged declaration maps.
- Document service-specific schema types and add their performance budget plus editor completion/hover regression checks.
- **Breaking:** `fromSelect` requires explicit target columns and ordered selections with compatible positional types. Add `.columns(...)` and replace table stars with explicit selections.
- **Breaking:** typed SELECT execution pins JSON result settings and outer-join null behavior. Conflicting overrides fail before execution; use `leftJoinNullable` for null-extended joins. A query and its nested queries must use one outer-join null mode.
- Quote syntax-bearing identifiers in compiled queries and values inserts.
- Align the GitHub/npm README, compatibility policy, and pre-1.0 positioning. Keep classic TypeScript tooling while checking native TypeScript 7 compatibility.

## [0.9.1] - 2026-08-19

### Changed

- Reduce TypeScript compilation cost for large schemas by validating selected
  sources and dictionaries directly instead of repeatedly classifying every
  database object.

## [0.9.0] - 2026-08-19

### Added

- Add typed `ARRAY JOIN` and `LEFT ARRAY JOIN`, including array-to-element result type refinement.
- Add `LIMIT BY` with optional per-group offsets and expression callbacks.
- Add `GROUP BY ... WITH TOTALS` with `executeWithTotals()` for separate typed rows and totals.
- Add lazy `stream()` execution as an async iterable of decoded `JSONEachRow` results.
- Add typed `argMin`, `argMax`, and parametric `quantile` aggregate helpers.

### Changed

- **Breaking:** publish the canonical package as `quarry`; existing
  `@oorestisime/quarry` users can update to the `0.8.1` compatibility wrapper
  before migrating their dependency and imports.
- Refuse buffered or streaming `WITH TOTALS` execution when it would silently discard the separate totals result.
- Expand the documentation with feature guides, a roadmap, corrected source links, site metadata, sitemap and robots routes, and cleaner search results.

## [0.8.0] - 2026-04-24

### Added

- Add typed ClickHouse dictionary support with `TypedDictionary<Row>` and expression helpers for `dictGet`, `dictGetOrDefault`, and `dictHas`, including composite-key and `RANGE_HASHED` lookups.
- Generate dictionary interfaces from ClickHouse dictionary attributes during introspection and include them in the generated `DB` type.
- Add JSON config support for `quarry introspect` via `--config`, covering existing introspection options with CLI-over-config-over-env precedence.
- Add introspection `imports` and per-column `typeOverrides` so generated row interfaces can use application-specific TypeScript types for broad ClickHouse columns such as JSON payloads.

### Changed

- Keep introspection output header minimal by only marking the file as autogenerated.

## [0.7.0] - 2026-04-23

### Changed

- **Breaking:** `execute()`, `executeTakeFirst()`, and `executeTakeFirstOrThrow()` now accept `ClickHouseExecutionOptions` (an options bag) instead of an optional `ClickHouseClient`. If you were passing a client instance directly, pass it as `{ client }` instead.

### Added

- Pass ClickHouse execution options (`queryId`, `clickhouse_settings`) through `execute()` on select and insert builders.
- Accept pre-built `Expression` objects in `where`, `prewhere`, and `having`.
- Add heavy-hitter expression helpers: `if`, `least`, `greatest`, `ceil`, `floor`, `countDistinct`, `now64`, `toUInt8`, `toYear`, `toMonth`.
- Allow `.with()` to accept a pre-built `SelectQueryBuilder` for CTEs.

## [0.6.0] - 2025-04-11

### Added

- Initial release with typed selects and inserts, including `INSERT INTO ... SELECT`.
- Joins, subqueries, and CTEs.
- `FINAL`, `PREWHERE`, `GROUP BY`, and `HAVING`.
- `toSQL()` and `execute()`.

[Unreleased]: https://github.com/oorestisime/quarry/compare/v0.12.0...HEAD
[0.12.0]: https://github.com/oorestisime/quarry/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/oorestisime/quarry/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/oorestisime/quarry/compare/v0.9.1...v0.10.0
[0.9.1]: https://github.com/oorestisime/quarry/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/oorestisime/quarry/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/oorestisime/quarry/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/oorestisime/quarry/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/oorestisime/quarry/releases/tag/v0.6.0
