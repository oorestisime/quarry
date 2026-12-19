import { strict as assert } from "node:assert";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { createClient } from "@clickhouse/client";
import {
  createAnalyticsDB,
  reminderCandidates,
  dailyActivity,
  latestEvents,
  filteredCounts,
  activityPage,
  exportEvents,
  backfillWindow,
} from "../src/recipes";

function codeBlock(source: string, language: string): string {
  const block = source.match(new RegExp("```" + language + "\\n([\\s\\S]*?)```"));
  assert.ok(block, `Missing ${language} example`);
  return block[1].trim();
}

function normalizeSQL(sql: string): string {
  return sql.replace(/;$/, "").replace(/\s+/g, " ").trim();
}

test("docs recipes compile and return their displayed ClickHouse results", async () => {
  const client = createClient({
    url: process.env.CLICKHOUSE_URL ?? "http://localhost:8123",
    username: "quarry",
    password: "quarry",
    database: "analytics",
  });
  const db = createAnalyticsDB(client);
  const start = "2026-08-01 10:00:00";
  const boundary = "2026-08-03 10:00:00";
  const end = "2026-08-05 10:00:00";
  const recipes = [
    ["reminder-candidates", reminderCandidates(db, 1)],
    ["backfill-window", backfillWindow(db, 1, start, boundary)],
    ["daily-activity", dailyActivity(db, 1)],
    ["latest-event", latestEvents(db, 1)],
    [
      "optional-filters",
      filteredCounts(db, 1, { from: "2026-08-04 00:00:00", eventType: "purchase" }),
    ],
    ["pagination", activityPage(db, 1, 2)],
    ["streaming-export", exportEvents(db, 1)],
  ] as const;
  try {
    const readme = await readFile(new URL("../../../README.md", import.meta.url), "utf8");
    const homepage = await readFile(
      new URL("../../../docs/app/(home)/page.tsx", import.meta.url),
      "utf8",
    );
    const source = await readFile(new URL("../src/recipes.ts", import.meta.url), "utf8");
    const chain = source.match(/\/\/ #region latestEvents\b.*?return db([^;]+);/s)?.[1];
    assert.ok(chain, "Missing latestEvents query");
    const [snippet, resultType] = codeBlock(readme, "ts").split("\n// ");
    const compact = (text: string) => text.replace(/\s+\./g, ".");
    assert.ok(
      compact(snippet).includes(compact(`await db${chain}.execute()`)),
      "README query differs from the latestEvents recipe",
    );
    assert.ok(homepage.includes(snippet), "README and homepage queries differ");
    assert.ok(
      resultType && homepage.includes(resultType),
      "README and homepage result types differ",
    );
    const { query, params } = latestEvents(db, 1).toSQL();
    assert.ok(
      normalizeSQL(homepage).includes(normalizeSQL(query)),
      "Homepage SQL differs from the builder output",
    );
    assert.deepEqual(params, { p0: 1 });
    assert.ok(homepage.includes(`{ p0: ${params.p0} }`), "Homepage parameter differs");

    // Run the diagnostics guide's CLI example, then its suggested fix.
    const checker = await readFile(
      new URL("../../../docs/content/docs/guides/diagnostics.mdx", import.meta.url),
      "utf8",
    );
    const original = codeBlock(checker, "bash").match(/^echo "([^"]+)" \|/m)?.[1];
    assert.ok(original, "Missing SQL in the CLI example");
    for (const [query, expected] of [
      [original, "4"],
      [original.replace("count(", "countIf("), "2"],
    ] as const) {
      const result = await client.query({ query, format: "TabSeparated" });
      assert.equal((await result.text()).trim(), expected, query);
    }

    for (const [name, query] of recipes) {
      const doc = await readFile(
        new URL(`../../../docs/content/docs/recipes/${name}.mdx`, import.meta.url),
        "utf8",
      );
      assert.equal(normalizeSQL(query.toSQL().query), normalizeSQL(codeBlock(doc, "sql")), name);
      const expected: unknown = JSON.parse(codeBlock(doc, "json"));
      if (name === "streaming-export") {
        const rows = [];
        for await (const row of query.stream()) rows.push(row);
        assert.deepEqual(rows, expected, name);
      } else {
        assert.deepEqual(await query.execute(), expected, name);
      }
    }
    assert.deepEqual(await dailyActivity(db, 2).execute(), [{ day: "2026-08-01", events: "1" }]);
    assert.deepEqual(await reminderCandidates(db, 2).execute(), [
      { user_id: "2001", signups: "1", purchases: "0" },
    ]);
    assert.deepEqual(await filteredCounts(db, 1, { from: "2026-08-01 00:00:00" }).execute(), [
      { event_type: "purchase", events: "2" },
      { event_type: "signup", events: "2" },
    ]);
    assert.deepEqual(await activityPage(db, 1, 4).execute(), []);
    const first = await backfillWindow(db, 1, start, boundary).execute();
    const second = await backfillWindow(db, 1, boundary, end).execute();
    assert.deepEqual([...first, ...second], await exportEvents(db, 1).execute());
  } finally {
    await client.close();
  }
});
