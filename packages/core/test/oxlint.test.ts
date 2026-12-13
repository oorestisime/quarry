import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import { createClickHouseDB } from "../src";

// Use Oxlint itself: the scope manager and TS wrapper nodes are part of its
// experimental JS plugin API and aren't exercised by a mock AST.
function lint(source: string, dbImports?: Record<string, string>) {
  const dir = mkdtempSync(join(tmpdir(), "quarry-lint-"));
  try {
    writeFileSync(join(dir, "probe.ts"), source);
    writeFileSync(
      join(dir, ".oxlintrc.json"),
      JSON.stringify({
        jsPlugins: [fileURLToPath(new URL("../src/oxlint.mjs", import.meta.url))],
        rules: { "quarry/no-discarded-query": ["error", { dbImports }] },
      }),
    );
    const binary = fileURLToPath(new URL("../../../node_modules/.bin/oxlint", import.meta.url));
    const result = spawnSync(binary, ["-f", "json", "probe.ts"], { cwd: dir, encoding: "utf8" });
    if (result.error) throw result.error;
    expect([0, 1], result.stderr || result.stdout).toContain(result.status);
    const report = JSON.parse(result.stdout);
    expect(report.number_of_files).toBe(1);
    return report.diagnostics
      .filter((d: { code: string }) => d.code === "quarry(no-discarded-query)")
      .map((d: { labels: { span: { line: number } }[] }) => d.labels[0].span.line)
      .sort((a: number, b: number) => a - b);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

it("reports one lost change per chain, including guards and conditional branches", () => {
  const source = `
import { createClickHouseDB as make } from "quarry";
import * as Q from "quarry";
const db = make<DB>();
let q = db.selectFrom("events").selectAll();
if (tenant) q.where("tenant", "=", tenant); // lost
q = q.where("tenant", "=", tenant);
q = enabled ? q.limit(1) : q;
q = q ?? q.final();
const alias = q;
enabled && alias.whereNull("sent_at").limit(1); // lost
enabled ? q.final() : log(); // lost
void q.settings({ max_threads: 2 }); // lost
await q.orderBy("created_at"); // lost
(alias as Query).whereNotNull("sent_at"); // lost
db.with("e", q).selectFrom("e").prewhereRef("id", "=", "other"); // lost
Q.createClickHouseDB<DB>().selectFrom("events").groupBy("id").having("id", ">", 1); // lost
await q.where("id","=",2).execute();
const filtered = enabled && q.where("id", "=", 3);
const transform = () => q.where("id", "=", 4);
use(q.limit(1));
q.where("id", "=", 5).toSQL();
`;
  const expected = source
    .split("\n")
    .flatMap((line, index) => (line.includes("// lost") ? [index + 1] : []));
  expect(lint(source)).toEqual(expected);
});

it("follows configured imports and keeps table, insert and SELECT modifiers distinct", () => {
  const source = `import db from "./db";
import * as shared from "./shared";
const t = db.table("events");
t.final();
const insert = shared.analytics.insertInto("events");
insert.columns("id").values(rows);
insert.values(rows).execute();
shared.other.insertInto("events").values(rows);
let q = db.selectFrom("events");
q = active ? q.final() : other;
q.limit(1);
let mixed = db.selectFrom("events");
mixed = enabled && mixed.limit(1);
mixed.final();`;
  expect(lint(source)).toEqual([]);
  expect(lint(source, { "./db": "default", "./shared": "analytics" })).toEqual([4, 6]);
});

it("covers every SELECT modifier when the builder API grows", () => {
  const db = createClickHouseDB<{ events: { id: number } }>();
  const internalOrTerminal = new Set([
    "constructor",
    "next",
    "eb",
    "getPredicateClickHouseType",
    "getBoundPredicateClickHouseType",
    "resolveScopeColumn",
    "resolveSelectionColumns",
    "resolveSelectAllColumns",
    "getOutputColumns",
    "as",
    "addPredicate",
    "addExpressionCondition",
    "addJoin",
    "addArrayJoin",
    "toSQL",
    "getClient",
    "execute",
    "executeWithTotals",
    "stream",
    "executeTakeFirst",
    "executeTakeFirstOrThrow",
    "toAST",
  ]);
  const methods = Object.getOwnPropertyNames(Object.getPrototypeOf(db.selectFrom("events"))).filter(
    (name) => !internalOrTerminal.has(name),
  );
  const source = `import {createClickHouseDB} from "quarry";
const q = createClickHouseDB().selectFrom("events");
${methods.map((name) => `q.${name}();`).join("\n")}`;
  expect(lint(source)).toEqual(methods.map((_, i) => i + 3));
});

it("requires a known binding and stops on shadowing and unknown reassignments", () => {
  const source = `import { db as analytics, other } from "./analytics";
import { createClickHouseDB as make } from "quarry";
import { createClickHouseDB } from "./other";
analytics.selectFrom("events").whereNull("sent_at");
other.selectFrom("events").whereNull("sent_at");
createClickHouseDB().selectFrom("events").whereNull("sent_at");
function shadow(analytics) { analytics.selectFrom("events").final(); }
function shadowFactory(make) { make().selectFrom("events").limit(1); }
let replaced = make().selectFrom("events");
replaced = other.selectFrom("events");
replaced.limit(1);
const q = make().selectFrom("events");
function inner(q) { q.where("id", "=", 3); }
wrapper(q).orderBy("id");
`;
  expect(lint(source)).toEqual([]);
  expect(lint(source, { "./analytics": "db" })).toEqual([4]);
});
