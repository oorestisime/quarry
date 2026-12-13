import { describe, expect, it } from "vitest";
import { createClickHouseDB, param, sql } from "../src";
import { createChecker, type Diagnostic } from "../src/diagnostics";

const ddl = `CREATE TABLE users (
  tenant UInt32, id UInt64, revision UInt32, deleted UInt8, label Nullable(String),
  attrs Map(String,String), flags Map(String,Nullable(UInt8)), tags Array(String),
  other LowCardinality(Nullable(String)), also String NULL, notes Array(Nullable(String)), doc String
) ENGINE=ReplacingMergeTree(revision) ORDER BY (tenant,id);`;
const settings = { join_use_nulls: 0, transform_null_in: 0 };
const { checkSql } = createChecker({ ddl, settings });
const join = "SELECT e.id FROM events e LEFT JOIN users u ON e.id=u.id WHERE ";
const pre = "SELECT id FROM users FINAL PREWHERE ";
const examples: [Diagnostic["rule"], string][] = [
  ["count-predicate", "SELECT COUNT(id>0) FROM users"],
  ["count-predicate", "SELECT count(label IS NOT NULL) FROM users"],
  ["literal-null-comparison", "SELECT id FROM users WHERE NULL <> label"],
  ["literal-null-comparison", "SELECT * FROM (SELECT * FROM x WHERE id=NULL)"],
  ["unordered-limit-by", "SELECT * FROM users LIMIT 1 BY tenant"],
  ["unordered-limit-by", "SELECT * FROM (SELECT * FROM t LIMIT 1 BY k) ORDER BY t"],
  ["prewhere-before-final", pre + "tenant=1 AND deleted=0"],
  ["prewhere-before-final", pre + "arrayExists(x -> x != '', tags)"],
  ["prewhere-before-final", "SELECT id FROM users AS u FINAL PREWHERE u.deleted={p0:UInt8}"],
  ["prewhere-before-final", `WITH x AS (${pre}deleted=0) SELECT * FROM x`],
  ["default-filled-left-join", join + "u.id IS NULL"],
  ["default-filled-left-join", join + "isNull(u.id) SETTINGS join_use_nulls=0"],
  ["count-default-join", "SELECT count(u.id) FROM events e LEFT JOIN users u ON e.id=u.id"],
  ["nullable-join-payload", join + "u.label IS NULL"],
  ["outer-join-collection", join + "u.attrs IS NULL SETTINGS join_use_nulls=1"],
  ["array-index-miss", "SELECT indexOf(tags,'x') IS NULL FROM users"],
  ["repeated-array-join", "SELECT arrayJoin(tags), arrayJoin(tags) FROM users"],
  ["unaligned-group-arrays", "SELECT groupArray(id), groupArray(label) FROM users"],
  ["datetime64-epoch-unit", "SELECT toDateTime64(1700000000000, 3)"],
  ["map-missing-default", "SELECT * FROM users WHERE attrs['k'] IS NULL"],
  ["null-in-set", "SELECT id FROM users WHERE label NOT IN ('x',NULL)"],
  ["null-in-set", "SELECT id FROM users WHERE label IN ['x',NULL]"],
  ["null-in-set", "SELECT id FROM users WHERE label IN (NULL,{x:String})"],
  ["nullable-extremum-value", "SELECT argMin(label,revision) FROM users"],
  ["nullable-extremum-value", "SELECT argMax(u.label,revision) FROM users u"],
  ["nullable-extremum-value", "SELECT argMax(other,revision) FROM users"],
  ["default-filled-left-join", join + "u.id IS NOT NULL"],
  ["default-filled-left-join", join.replace("e.id FROM", "ifNull(u.id, 5) FROM") + "1"],
  ["default-filled-left-join", join.replace("e.id FROM", "coalesce(u.id, 5) FROM") + "1"],
  ["array-missing-default", "SELECT tags[1] IS NULL FROM users"],
  ["array-missing-default", "SELECT tags[-1] IS NOT NULL FROM users"],
  ["array-search-default", "SELECT arrayLast(x -> x='a', tags) IS NULL FROM users"],
  ["json-missing-default", "SELECT JSONExtractInt(doc,'k') IS NOT NULL FROM users"],
  ["integer-conversion-overflow", "SELECT toInt8(-129)"],
  ["integer-conversion-overflow", "SELECT toUInt64(-1)"],
  ["integer-conversion-overflow", "SELECT toInt64(9223372036854775808)"],
  ["decimal-float-truncation", "SELECT toDecimal64(-1.15, 2)"],
  ["prewhere-before-final", "SELECT id FROM users PREWHERE deleted=0 SETTINGS final=1"],
  ["unmerged-replacing-count", "SET final=0; SELECT count(*) FROM users"],
  [
    "ignored-null-extreme",
    "SELECT least(label, '') IS NULL FROM users SETTINGS least_greatest_legacy_null_behavior=0",
  ],
];
const safe = [
  "SELECT count(*), count(id), count(label), countIf(id=2), count(DISTINCT id>0) FROM users",
  "SELECT 'label = NULL', 'count(x > 5)' /* LIMIT 1 BY id */",
  "SELECT label IS NULL, label IS NOT DISTINCT FROM NULL FROM users",
  "SELECT * FROM users ORDER BY revision DESC, id LIMIT 1 BY tenant",
  "SELECT DISTINCT ON (tenant) * FROM users",
  "SELECT tenant, id FROM users LIMIT 1 BY ALL",
  "SELECT tenant, id FROM users LIMIT 1 BY tenant, id",
  "SELECT * FROM users_by_label(label=NULL)",
  "SELECT * FROM users_by_label(label={v:Nullable(String)})",
  "SELECT NULL = SOME([NULL]), NULL <> ALL([NULL])",
  pre + "tenant=2 AND id=4 WHERE deleted=0",
  "SELECT id FROM users PREWHERE deleted=0",
  "SELECT id FROM users FINAL WHERE deleted=0",
  "SELECT id FROM users FINAL PREWHERE unknown=0",
  "SELECT id FROM other.users FINAL PREWHERE deleted=0",
  "SELECT id FROM users FINAL PREWHERE id IN (SELECT deleted FROM elsewhere)",
  pre + "arrayExists(deleted -> deleted > 0, [1])",
  "SELECT * FROM users WHERE mapContains(attrs,'k') OR flags['k'] IS NULL",
  "SELECT notes[1] IS NULL, tags[0] IS NULL, tags[revision] IS NULL FROM users",
  "SELECT arrayFirst(x -> x='a', notes) IS NULL, arrayLastOrNull(x -> x='a', tags) IS NULL FROM users",
  "SELECT JSONExtractString(label, 'x') IS NULL, JSONExtract(doc, 'x', 'Nullable(String)') IS NULL FROM users",
  "SELECT JSONExtractString(doc, label) IS NULL, JSON_VALUE(doc,'$.x') IS NULL FROM users",
  "SELECT arrayJoin(tags), arrayJoin(notes) FROM users",
  "SELECT arrayJoin(tags) FROM users UNION ALL SELECT arrayJoin(tags) FROM users",
  "SELECT groupArray(tenant), groupArray(id), groupArray(tuple(label)) FROM users",
  "SELECT toDecimal64('1.15', 2), toDecimal64(1.25, 2), toDecimal64(1.155, 2)",
  "SELECT toUInt8(255), toInt8(-128), toInt8(127), toUInt8OrNull('256'), toInt64(9223372036854775807)",
  "SELECT toDateTime64(1700000000,3), toDateTime64('2024-01-01',3), fromUnixTimestamp64Milli(1700000000000)",
  "SELECT toDateTime64({v:Int64},3), toUInt8({v:Int64}), toDecimal64({f:Float64},2)",
  "SELECT count() FROM users",
  "SELECT count() FROM users SETTINGS final=1",
  "SET final=1; SELECT count() FROM users",
  "SELECT count() FROM users FINAL SETTINGS final=0",
  "SELECT count() OVER () FROM users SETTINGS final=0",
  "SELECT count() FROM users GROUP BY id SETTINGS final=0",
  "SELECT count() FROM events SETTINGS final=0",
  "SELECT least(label, '') IS NULL FROM users",
  "SELECT least(label, other) IS NULL FROM users SETTINGS least_greatest_legacy_null_behavior=0",
  "SELECT greatest(label,'x') IS NULL FROM users SETTINGS least_greatest_legacy_null_behavior=1",
  "SELECT tags[1] IS NULL FROM (SELECT tags FROM users)",
  "WITH users AS (SELECT tags FROM other) SELECT tags[1] IS NULL FROM users",
  "SELECT arrayExists(tags -> tags[1] IS NULL, [notes]) FROM users",
  pre + "deleted=0 SETTINGS apply_prewhere_after_final=1",
  "SET apply_prewhere_after_final=1; " + pre + "deleted=0",
  join + "u.label IS NOT NULL",
  join.replace("e.id=u.id", "e.label=u.label") + "u.label IS NULL",
  join.replace("e.id FROM", "count(u.label) FROM") + "1",
  join.replace("e.id FROM", "count(DISTINCT u.id) FROM").replace(" WHERE ", ""),
  join.replace("ON e.id=u.id", "USING(id)") + "u.id IS NULL",
  "SELECT argMax(tuple(label),revision).1, argMax(tenant,id) FROM users",
  "SELECT label IN ('x',NULL) FROM users SETTINGS transform_null_in=1",
  "SELECT * FROM users WHERE label IN (SELECT x FROM b)",
  join + "u.id IS NULL SETTINGS join_use_nulls=1",
  "SET join_use_nulls=1; " + join + "u.id IS NULL",
  join + "u.label IS NULL OR u.other IS NULL OR u.also IS NULL",
  join + "e.id IS NULL",
  join + "u.missing IS NULL",
  join + "e.id IN (SELECT id FROM other u WHERE u.id IS NULL)",
  join.replace("LEFT JOIN", "LEFT ANTI JOIN") + "u.id IS NULL",
  "WITH users AS (SELECT id FROM src) " + join + "u.id IS NULL",
  join.replace("users u", "(SELECT id FROM users) u") + "u.id IS NULL",
  "SELECT x = NaN, y != inf FROM t",
  "SELECT u.id IS NULL FROM events e LEFT JOIN users u ON e.id=u.id GROUP BY u.id WITH ROLLUP SETTINGS group_by_use_nulls=1",
  "WITH [NULL] AS tags SELECT tags[1] IS NULL FROM users",
  "SELECT tags[1] IS NULL FROM users ARRAY JOIN notes AS tags",
  "SELECT indexOf(tags,'x') = 0 FROM users",
  "SELECT * FROM users WHERE label IN ('x', NULL) SETTINGS transform_null_in=DEFAULT",
  "SET join_use_nulls=DEFAULT; " + join + "u.id IS NULL",
];

describe("ClickHouse semantics", () => {
  it.each(examples)("detects %s: %s", (rule, query) => {
    const findings = checkSql(query);
    expect(findings.map((hit) => hit.rule)).toEqual([rule]);
    expect(findings[0].docs).toMatch(/^https:\/\/clickhouse\.com\/docs\//);
  });
  it.each(safe)("avoids assumptions: %s", (query) => {
    expect(checkSql(query)).toEqual([]);
  });

  it("only reports a non-key PREWHERE when the sorting key is known", () => {
    for (const schema of [
      ddl.replace("(tenant,id)", "(tenant,deleted,id)"),
      ddl.replace("(tenant,id)", "(tenant,intHash64(id))"),
      ddl.replace("ReplacingMergeTree(revision)", "MergeTree"),
    ])
      expect(createChecker({ ddl: schema }).checkSql(pre + "deleted=0")).toEqual([]);
  });

  it("uses explicit settings and physical metadata, scoped to a single input", () => {
    const checker = createChecker({ ddl });
    const query = join + "u.id IS NULL";
    expect(createChecker({ settings }).checkSql(query)).toEqual([]);
    expect(checker.checkSql(query)).toEqual([]);
    expect(checker.checkSql("SELECT label IN ('x',NULL) FROM users")).toEqual([]);
    for (const text of [
      `SET join_use_nulls=0; ${query}`,
      `${query} FORMAT JSON SETTINGS join_use_nulls=0`,
      `SELECT * FROM (${query}) SETTINGS join_use_nulls=0`,
    ])
      expect(checker.checkSql(text)).toMatchObject([{ rule: "default-filled-left-join" }]);
    expect(checker.checkSql(query)).toEqual([]);
    expect(checkSql(`SELECT * FROM (${query}) SETTINGS join_use_nulls=1`)).toEqual([]);
    expect(checkSql("SET join_use_nulls=1; " + query + " SETTINGS join_use_nulls=0")).toHaveLength(
      1,
    );
  });

  it("keeps local join overrides scoped to the subquery", () => {
    const query = join + "u.id IS NULL";
    expect(
      checkSql(`SELECT * FROM (${query} SETTINGS join_use_nulls=1) SETTINGS join_use_nulls=0`),
    ).toEqual([]);
    expect(
      checkSql(`SELECT * FROM (${query} SETTINGS join_use_nulls=0) SETTINGS join_use_nulls=1`),
    ).toMatchObject([{ rule: "default-filled-left-join" }]);
  });

  it("recognizes NULL in exact integer arrays without mistaking strings for NULL", () => {
    const query = "SELECT id FROM users WHERE id IN {ids:Array(Nullable(UInt64))}";
    expect(checkSql(query, { ids: "[9007199254740993,NULL]" })).toMatchObject([
      { rule: "null-in-set" },
    ]);
    expect(checkSql(query, { ids: "[9007199254740993]" })).toEqual([]);
    expect(
      checkSql("SELECT label FROM users WHERE label IN {v:Array(Nullable(String))}", {
        v: "['a,NULL,b']",
      }),
    ).toEqual([]);
  });

  it("preserves source locations and distinguishes warnings from advice", () => {
    expect(
      checkSql(
        "SELECT count(x > 0) FROM t;\nSELECT 1 WHERE y != NULL;\nSELECT id FROM users LIMIT 1 BY tenant",
      ),
    ).toMatchObject([
      { line: 1, column: 8, severity: "warning", rule: "count-predicate" },
      { line: 2, column: 16, severity: "warning", rule: "literal-null-comparison" },
      { line: 3, severity: "advice", rule: "unordered-limit-by" },
    ]);
  });

  it("distinguishes view arguments from comparisons and checks shared operands once", () => {
    const sql = `SELECT toUInt8(256) BETWEEN 0 AND 5
FROM users_by_label(label={v:Nullable(String)}, age=toUInt8(258))
WHERE label={v:Nullable(String)}`;
    expect(checkSql(sql, { v: null })).toMatchObject([
      { rule: "integer-conversion-overflow", line: 1 },
      { rule: "integer-conversion-overflow", line: 2 },
      { rule: "literal-null-comparison", line: 3 },
    ]);
  });

  it("rejects ambiguous schema or unchecked SQL instead of reporting success", () => {
    expect(() => createChecker({ ddl: ddl + ddl })).toThrow(/Duplicate/);
    expect(() => createChecker({ ddl: "CREATE VIEW users (id UInt32) AS SELECT 1" })).toThrow(
      /CREATE TABLE/,
    );
    expect(() => createChecker({ ddl: "CREATE TABLE (" })).toThrow(/parse DDL/);
    expect(() => checkSql("SELECT (")).toThrow(/parse SQL at 1:/);
    expect(() => checkSql("SET final=0")).toThrow(/No SELECT/);
    expect(() => checkSql("SELECT 1; DROP TABLE users")).toThrow(/Only SELECT/);
  });
});

describe("introspected schema", () => {
  const table = {
    name: "users",
    engine: "ReplacingMergeTree",
    sortingKey: ["id"],
    columns: [
      { name: "id", type: "UInt64" },
      { name: "deleted", type: "UInt8" },
      { name: "label", type: "LowCardinality(Nullable(String))" },
      { name: "attrs", type: "Map(String, String)" },
      { name: "tags", type: "Array(String)" },
      { name: "doc", type: "JSON(max_dynamic_paths=64, key String)" },
    ],
  };
  const schema = { version: 1, database: "analytics", tables: [table] };
  const checker = createChecker({ schema, settings });

  it("resolves the selected database and known keys conservatively", () => {
    for (const name of ["users", "analytics.users"]) {
      expect(checker.checkSql(`SELECT * FROM ${name} FINAL PREWHERE deleted=0`)).toMatchObject([
        { rule: "prewhere-before-final" },
      ]);
      expect(checker.checkSql(`SELECT * FROM ${name} FINAL PREWHERE id=1`)).toEqual([]);
      expect(checker.checkSql(`SELECT attrs['active'] IS NULL FROM ${name}`)).toMatchObject([
        { rule: "map-missing-default" },
      ]);
    }
    expect(checker.checkSql("SELECT tags[2] IS NULL FROM staging.users")).toEqual([]);
    expect(
      checker.checkSql("WITH users AS (SELECT tags FROM other) SELECT tags[2] IS NULL FROM users"),
    ).toEqual([]);
    expect(
      checker.checkSql(
        "WITH users AS (SELECT tags FROM other) SELECT tags[2] IS NULL FROM analytics.users",
      ),
    ).toMatchObject([{ rule: "array-missing-default" }]);
    expect(checker.checkSql(join + "u.label IS NULL")).toMatchObject([
      { rule: "nullable-join-payload" },
    ]);
    expect(checker.checkSql(join + "u.tags IS NULL SETTINGS join_use_nulls=1")).toMatchObject([
      { rule: "outer-join-collection" },
    ]);
  });

  it("rejects ambiguous, corrupt or incompatible metadata", () => {
    const broken = { ...table, columns: [{ name: "id", type: "Array(" }] };
    expect(() => createChecker({ schema: { ...schema, tables: [broken] } })).toThrow(/users\.id/);
    expect(() => createChecker({ schema, ddl })).toThrow(/either/);
    for (const invalid of [
      { ...schema, version: 2 },
      { ...schema, tables: [] },
      { ...schema, tables: [table, table] },
      { ...schema, tables: [{ ...table, sortingKey: ["unknown"] }] },
      { ...schema, tables: [{ ...table, columns: [...table.columns, table.columns[0]] }] },
      { ...schema, tables: [{ ...table, columns: [{ name: "id", type: "UInt64, extra UInt8" }] }] },
    ])
      expect(() => createChecker({ schema: invalid })).toThrow();
  });
});

describe("Quarry execution context", () => {
  const checker = createChecker({ ddl });
  const db = createClickHouseDB<{
    events: { id: string; kind: string | null };
    users: { id: string; tags: string[]; label: string | null };
  }>();
  const events = db.selectFrom("events as e").select("e.id");
  const missing = events.leftJoin("users as u", "e.id", "u.id").whereNull("u.id");
  const nullable = events.leftJoinNullable("users as u", "e.id", "u.id");

  it("uses the actual join policy, even for nested builders", () => {
    expect(checker.checkSql(missing.toSQL().query)).toEqual([]);
    expect(checker.checkQuery(missing)).toMatchObject([
      { rule: "default-filled-left-join", message: expect.stringContaining(".leftJoinNullable()") },
    ]);
    expect(checker.checkQuery(db.selectFrom(missing.as("inner_rows")).select("id"))).toMatchObject([
      { rule: "default-filled-left-join" },
    ]);
    expect(checker.checkQuery(nullable.whereNull("u.id"))).toEqual([]);
    expect(checker.checkQuery(nullable.whereNull("u.label"))).toMatchObject([
      { rule: "nullable-join-payload", severity: "advice" },
    ]);
    expect(checker.checkQuery(nullable.whereNull("u.tags"))).toMatchObject([
      { rule: "outer-join-collection", message: expect.stringContaining(".leftAntiJoin()") },
    ]);
    expect(checker.checkQuery(events.leftAntiJoin("users as u", "e.id", "u.id"))).toEqual([]);
    expect(() => createChecker({ settings: { join_use_nulls: 1 } }).checkQuery(missing)).toThrow(
      /join_use_nulls/,
    );
  });

  it("distinguishes identical SQL using bindings without disclosing them", () => {
    const stamp = (value: number) => events.where(sql`toDateTime64(${value}, 3) < now64(3)`);
    const millis = stamp(1700000000000);
    const seconds = stamp(1700000000);
    expect(millis.toSQL().query).toBe(seconds.toSQL().query);
    const findings = checker.checkQuery(millis);
    expect(findings).toMatchObject([{ rule: "datetime64-epoch-unit" }]);
    expect(JSON.stringify(findings)).not.toContain("1700000000000");
    expect(checker.checkQuery(seconds)).toEqual([]);
    expect(
      checker.checkQuery(events.select(sql`toDecimal64(${1.15},2)`.as("amount"))),
    ).toMatchObject([{ rule: "decimal-float-truncation" }]);
    expect(checker.checkQuery(events.select(sql`toUInt8(${256})`.as("small")))).toMatchObject([
      { rule: "integer-conversion-overflow" },
    ]);
  });

  it("checks nullable parameters and honors SQL overrides", () => {
    expect(
      checker.checkQuery(events.where("e.kind", "=", param(null, "Nullable(String)"))),
    ).toMatchObject([{ rule: "literal-null-comparison" }]);
    const list = events.where("e.kind", "in", param(["event", null], "Array(Nullable(String))"));
    expect(checker.checkQuery(list)).toEqual([]);
    const request = createChecker({ settings });
    expect(request.checkQuery(list)).toMatchObject([{ rule: "null-in-set" }]);
    expect(request.checkQuery(list.settings({ transform_null_in: 1 }))).toEqual([]);
  });
});
