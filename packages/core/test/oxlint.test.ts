import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";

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
    const result = spawnSync("oxlint", ["-f", "json", "probe.ts"], { cwd: dir, encoding: "utf8" });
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
