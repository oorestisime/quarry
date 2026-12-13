// Each pair must both trigger the right diagnostic and change actual results.
// ClickHouse Local runs in a disposable container, without a network or mounts.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createChecker } from "../packages/core/dist/diagnostics.mjs";

const versions = {
  "24.8.14.39": "1ffa82edee000a42c09313bd9f1293d94c570aee74babc1b3ca9983a35fa597b",
  "25.8.32.4": "7c39abeb161d627fa3ca6a1e5f6241ecdc24501e8463486e61b80be3ab4471b0",
  "26.7.3.19": "f90a77560f72b10802106ee49e9870e41668cbc496e280c3911f6e3b216657f3",
  "26.9.1.1629": "42acb460c63b4e76b64bea7798b9e414178d59ef42eb92e86fe2abf7ceb6c51c",
};
const ddl = `
CREATE TABLE events (id UInt32, tags Array(String), note Nullable(String), doc String) ENGINE=Memory;
CREATE TABLE users (id UInt32, label String, note Nullable(String), tags Array(String), attrs Map(String,String)) ENGINE=Memory;
CREATE TABLE versions (id UInt32, revision UInt32) ENGINE=ReplacingMergeTree(revision) ORDER BY id;`;
const setup = `${ddl}
CREATE VIEW by_value AS SELECT {n:Nullable(UInt32)} AS n;
INSERT INTO events VALUES (1,['a','b'],'a','{"src":""}'),(2,[],NULL,'{}'),(3,['c'],'c','{}');
INSERT INTO users VALUES (1,'a',NULL,['a'],{'k':'x'}),(2,'b','b',[],{});
SYSTEM STOP MERGES versions;
INSERT INTO versions VALUES (1,1),(2,1);
INSERT INTO versions VALUES (1,2);`;
const { checkSql } = createChecker({ ddl });
const view = "SELECT isNull(n) FROM by_value(n=NULL)";
assert.deepEqual(checkSql(view), []);
const ids = "[9007199254740993,NULL]";
const boundSet = `SELECT count() FROM (SELECT arrayJoin(${ids}) AS x)
  WHERE x IN {ids:Array(Nullable(UInt64))} SETTINGS transform_null_in=`;
assert.deepEqual(
  checkSql(boundSet + "0", { ids }).map((hit) => hit.rule),
  ["null-in-set"],
);
assert.deepEqual(checkSql(boundSet + "1", { ids }), []);
const join = "FROM events e LEFT JOIN users u ON e.id=u.id";
const count = "SELECT count() FROM events WHERE ";
const unmatched = "SELECT count() FROM events e LEFT ANTI JOIN users u ON e.id=u.id";
const matches = `SELECT count(u.id) ${join} SETTINGS join_use_nulls=`;
const nullable = `SELECT count() ${join} WHERE u.note IS NULL SETTINGS join_use_nulls=`;
const expand = (expr) =>
  `SELECT count() FROM (SELECT arrayJoin(tags) AS a, arrayJoin(${expr}) AS b FROM events)`;
const stamp = " = toDateTime64('2023-11-14 22:13:20',3,'UTC')";
const pairs = [
  // rule, suspect query, observed scalar, corrected query for the stated intent, expected scalar
  [
    "count-predicate",
    "SELECT count(id>1) FROM events",
    "3",
    "SELECT countIf(id>1) FROM events",
    "2",
  ],
  ["literal-null-comparison", count + "note=NULL", "0", count + "note IS NULL", "1"],
  [
    "null-in-set",
    count + "note IN ('a',NULL) SETTINGS transform_null_in=0",
    "1",
    count + "note='a' OR note IS NULL",
    "2",
  ],
  [
    "map-missing-default",
    "SELECT count() FROM users WHERE attrs['k'] IS NULL",
    "0",
    "SELECT count() FROM users WHERE NOT mapContains(attrs,'k')",
    "1",
  ],
  [
    "nullable-extremum-value",
    "SELECT isNull(argMax(note,id)) FROM events WHERE id<=2",
    "0",
    "SELECT isNull(argMax(tuple(note),id).1) FROM events WHERE id<=2",
    "1",
  ],
  [
    "unordered-limit-by",
    "SELECT number FROM numbers(3) LIMIT 1 BY intDiv(number,3)",
    "0",
    "SELECT number FROM numbers(3) ORDER BY number DESC LIMIT 1 BY intDiv(number,3)",
    "2",
  ],
  [
    "default-filled-left-join",
    `SELECT count() ${join} WHERE u.id IS NULL SETTINGS join_use_nulls=0`,
    "0",
    unmatched,
    "1",
  ],
  [
    "default-filled-left-join",
    `SELECT count() ${join} WHERE u.id IS NOT NULL SETTINGS join_use_nulls=0`,
    "3",
    `SELECT count() ${join} WHERE u.id IS NOT NULL SETTINGS join_use_nulls=1`,
    "2",
  ],
  [
    "default-filled-left-join",
    `SELECT coalesce(u.label,'missing') ${join} WHERE e.id=3 SETTINGS join_use_nulls=0`,
    "",
    `SELECT coalesce(u.label,'missing') ${join} WHERE e.id=3 SETTINGS join_use_nulls=1`,
    "missing",
  ],
  ["count-default-join", matches + "0", "3", matches + "1", "2"],
  ["nullable-join-payload", nullable + "1", "2", unmatched, "1"],
  [
    "outer-join-collection",
    `SELECT count() ${join} WHERE u.tags IS NULL SETTINGS join_use_nulls=1`,
    "0",
    unmatched,
    "1",
  ],
  [
    "outer-join-collection",
    `SELECT count() ${join} WHERE u.attrs IS NOT NULL SETTINGS join_use_nulls=1`,
    "3",
    `SELECT count() ${join} WHERE u.id IS NOT NULL SETTINGS join_use_nulls=1`,
    "2",
  ],
  ["array-missing-default", count + "tags[2] IS NULL", "0", count + "length(tags)<2", "2"],
  [
    "array-search-default",
    count + "isNull(arrayFirst(x -> x='a',tags))",
    "0",
    count + "isNull(arrayFirstOrNull(x -> x='a',tags))",
    "2",
  ],
  [
    "array-index-miss",
    count + "indexOf(tags,'a') IS NULL",
    "0",
    count + "indexOf(tags,'a')=0",
    "2",
  ],
  [
    "json-missing-default",
    count + "JSONExtractString(doc,'src') IS NULL",
    "0",
    count + "NOT JSONHas(doc,'src')",
    "2",
  ],
  ["repeated-array-join", expand("tags"), "3", expand("arrayConcat(tags,[])"), "5"],
  [
    "unaligned-group-arrays",
    "SELECT length(ids)=length(notes) FROM (SELECT groupArray(id) AS ids,groupArray(note) AS notes FROM events)",
    "0",
    "SELECT length(ids)=length(notes) FROM (SELECT groupArray(id) AS ids,groupArray(tuple(note)) AS notes FROM events)",
    "1",
  ],
  [
    "unmerged-replacing-count",
    "SELECT count(*) FROM versions SETTINGS final=0",
    "3",
    "SELECT count(*) FROM versions FINAL",
    "2",
  ],
  [
    "prewhere-before-final",
    "SELECT count() FROM versions FINAL PREWHERE revision=1",
    "2",
    "SELECT count() FROM versions FINAL WHERE revision=1",
    "1",
  ],
  ["integer-conversion-overflow", "SELECT toUInt8(256)", "0", "SELECT toUInt16(256)", "256"],
  [
    "decimal-float-truncation",
    "SELECT toDecimal64(1.15,2)",
    "1.14",
    "SELECT toDecimal64('1.15',2)",
    "1.15",
  ],
  [
    "datetime64-epoch-unit",
    "SELECT toDateTime64(1700000000000,3,'UTC')" + stamp,
    "0",
    "SELECT fromUnixTimestamp64Milli(1700000000000,'UTC')" + stamp,
    "1",
  ],
];
for (const [rule, suspect, before, fixed, after] of pairs) {
  const findings = checkSql(suspect);
  assert.deepEqual(
    findings.map((hit) => hit.rule),
    [rule],
    suspect,
  );
  assert(!findings[0].docs.endsWith("undefined"));
  assert.deepEqual(checkSql(fixed), [], fixed);
  assert.notEqual(before, after);
}
// Compare the entire set of affected prices, not just the docs' 1.15 example.
const affected = [];
for (let cents = 1; cents <= 10_000; cents++) {
  const findings = checkSql("SELECT toDecimal64({price:Float64},2)", { price: cents / 100 });
  if (findings.some((hit) => hit.rule === "decimal-float-truncation")) affected.push(cents);
}
const prices = `SELECT toString(arraySort(groupArray(number))) FROM numbers(1,10000)
  WHERE toDecimal64(number/100.,2) != toDecimal64(number,2)/100`;
for (const [version, digest] of Object.entries(versions)) {
  const queries = [["SELECT version()", version]];
  queries.push([view, "1"]);
  if (version.startsWith("26.9.")) {
    for (const [sql, value] of [
      ["SELECT NULL = SOME([NULL])", "1"],
      ["SELECT NULL <> ALL([NULL])", "0"],
    ]) {
      assert.deepEqual(checkSql(sql), []);
      queries.push([sql, value]);
    }
  }
  for (const [, suspect, before, fixed, after] of pairs)
    queries.push([suspect, before], [fixed, after]);
  // An unmatched row and a matched NULL are distinct cases. With the subcolumn
  // optimization, older builds omit the unmatched row for this specific query.
  const newer = version.startsWith("26.");
  const ignores = count + "greatest(note, '') IS NULL";
  const legacy = " SETTINGS least_greatest_legacy_null_behavior=";
  queries.push([ignores, version.startsWith("24.") ? "1" : "0"], [count + "note IS NULL", "1"]);
  if (!version.startsWith("24.")) {
    queries.push([ignores + legacy + "0", "0"], [ignores + legacy + "1", "1"]);
    assert.deepEqual(
      checkSql(ignores + legacy + "0").map((f) => f.rule),
      ["ignored-null-extreme"],
    );
    assert.deepEqual(checkSql(ignores + legacy + "1"), []);
  }
  queries.push(
    [boundSet + "0", "1"],
    [boundSet + "1", "2"],
    [nullable + "0, optimize_functions_to_subcolumns=1", newer ? "2" : "1"],
    [nullable + "0, optimize_functions_to_subcolumns=0", "2"],
  );
  if (newer)
    queries.push([
      "SELECT count() FROM versions FINAL PREWHERE revision=1 SETTINGS apply_prewhere_after_final=1",
      "1",
    ]);
  const controls = queries.length - 1 - 2 * pairs.length;
  queries.push([prices, JSON.stringify(affected)]);
  const result = spawnSync(
    "docker",
    [
      "run",
      "--rm",
      "-i",
      "--network",
      "none",
      "--entrypoint",
      "clickhouse",
      `clickhouse/clickhouse-server@sha256:${digest}`,
      "local",
      "--multiquery",
      `--param_ids=${ids}`,
      "--output-format",
      "TSV",
    ],
    { input: setup + "\n" + queries.map(([sql]) => sql + ";").join("\n"), encoding: "utf8" },
  );
  assert.equal(result.status, 0, result.stderr);
  const output = result.stdout.trimEnd().split("\n");
  assert.equal(output.length, queries.length, result.stdout);
  queries.forEach(([sql, expected], i) => assert.equal(output[i], expected, `${version}: ${sql}`));
  console.log(
    version,
    `${pairs.length} pairs and ${controls} controls passed. Exact decimal agreement (${affected.length}/10000 changed).`,
  );
}
