import Link from "next/link";
import { createChecker } from "quarry/diagnostics";
import { HighlightedCode } from "@/components/highlighted-code";
import { docsRelease } from "@/lib/release";
import { SqlCheck } from "./sql-check";

const example = `SELECT count(event_type = 'purchase')
FROM events
WHERE tenant_id = 1`;

const builder = `const query = db.selectFrom("events")
  .where("tenant_id", "=", 1)
  .selectExpr(eb => [
    eb.fn.countIf(
      eb.cmp("event_type", "=", "purchase")
    ).as("purchases"),
  ]);

const rows = await query.execute();
// Inferred: { purchases: string }[]
// Result:   [{ purchases: "2" }]`;

const recipes = [
  ["reminder-candidates", "Who signed up but never purchased?", "countIf · HAVING"],
  ["backfill-window", "How do I replay adjacent batches without overlaps?", "WHERE · stream()"],
  ["latest-event", "What was each user’s last event?", "ORDER BY · LIMIT BY"],
];

const link =
  "font-medium underline decoration-fd-border underline-offset-4 hover:decoration-current";
const eyebrow =
  "font-mono text-xs font-medium uppercase tracking-[0.14em] text-fd-muted-foreground";

export default function HomePage() {
  const initial = createChecker().checkSql(example);
  return (
    <main className="flex-1">
      <section className="mx-auto grid max-w-6xl items-center gap-10 px-6 py-12 md:py-20 lg:grid-cols-2 lg:gap-16">
        <div>
          <p className={eyebrow}>Quarry / ClickHouse SQL + TypeScript</p>
          <h1 className="mt-5 text-4xl font-semibold leading-[1.06] tracking-[-0.045em] sm:text-6xl">
            The query ran.
            <br />
            Is the count right?
          </h1>
          <p className="mt-6 max-w-lg text-lg leading-relaxed text-fd-muted-foreground">
            Check existing ClickHouse SQL for mistakes that change the answer. Or build queries in
            TypeScript with typed filters, inferred results and your own ClickHouse client.
          </p>
          <div className="my-7 flex flex-wrap gap-2 text-sm sm:gap-3 sm:text-base">
            <Link
              href="/docs/guides/diagnostics"
              className="rounded-lg bg-fd-foreground px-3 py-3 font-medium text-fd-background hover:opacity-85 sm:px-5"
            >
              Check SQL files →
            </Link>
            <Link
              href="#typescript"
              className="rounded-lg border border-fd-border px-3 py-3 font-medium hover:bg-fd-accent sm:px-5"
            >
              Build in TypeScript ↓
            </Link>
          </div>
          <p className="border-l-[3px] border-[#ffd322] pl-4 text-sm leading-6">
            In the{" "}
            <Link className={link} href="/docs/guides/getting-started">
              sample data
            </Link>
            , tenant 1 has two signups and two purchases. Using <code>count</code> here reports{" "}
            <strong>4 purchases</strong>. Try the fix or paste your own SELECT.
          </p>
        </div>
        <SqlCheck example={example} initial={initial} />
      </section>

      <section className="border-y border-fd-border bg-fd-muted/30">
        <div className="mx-auto grid max-w-6xl gap-10 px-6 py-12 md:grid-cols-2 lg:gap-16">
          <div>
            <p className={eyebrow}>
              Existing SQL · {docsRelease.published ? "CLI" : "Release preview"}
            </p>
            <h2 className="mt-3 text-2xl font-semibold tracking-tight">
              Check a whole directory offline.
            </h2>
            <p className="my-4 leading-relaxed text-fd-muted-foreground">
              Run <code>quarry check</code> on SQL files or stdin. Add a schema snapshot and known
              settings to catch mistakes like testing a default-filled join key for NULL.
            </p>
            <Link
              className={link}
              href="/docs/guides/diagnostics#generate-the-schema-automatically"
            >
              Generate a snapshot →
            </Link>
          </div>
          <div>
            <p className={eyebrow}>CI and coding agents</p>
            <h2 className="mt-3 text-2xl font-semibold tracking-tight">
              Find the line that needs a fix.
            </h2>
            <p className="my-4 leading-relaxed text-fd-muted-foreground">
              <code>quarry check --json</code> reports the file, line, rule and suggested fix. A
              warning exits 1. An unchecked input exits 2. Keep fixture tests for business rules
              like which tenants should appear.
            </p>
            <Link className={link} href="/docs/guides/diagnostics#check-existing-sql">
              Set up the CLI →
            </Link>
          </div>
        </div>
      </section>

      <section
        id="typescript"
        className="mx-auto grid max-w-6xl scroll-mt-14 items-center gap-10 px-6 py-16 lg:grid-cols-2 lg:gap-16"
      >
        <div>
          <p className={eyebrow}>TypeScript · npm install quarry</p>
          <h2 className="mt-4 text-3xl font-semibold tracking-tight sm:text-4xl">
            Build the same count in TypeScript.
          </h2>
          <p className="mt-5 leading-relaxed text-fd-muted-foreground">
            Keep <code>@clickhouse/client</code>. Define your tables as interfaces or
            <Link className={link} href="/docs/guides/introspection">
              {" "}
              generate types from ClickHouse
            </Link>
            . Change a selected column and TypeScript checks the code that reads it.
          </p>
          <p className="my-5 leading-relaxed text-fd-muted-foreground">
            Call <code>query.toSQL()</code> to see the SQL and bound parameters. The count comes
            back as a string because Quarry requests quoted UInt64 values to preserve precision.
          </p>
          <div className="flex flex-wrap gap-5">
            <Link className={link} href="/docs/guides/getting-started">
              Run the quickstart →
            </Link>
            <Link className={link} href="/playground">
              Try the builder →
            </Link>
          </div>
        </div>
        <div className="min-w-0 overflow-hidden rounded-xl border border-fd-border">
          <HighlightedCode
            language="typescript"
            code={builder}
            className="whitespace-pre-wrap break-words p-4 text-xs leading-6 sm:p-5 sm:text-[13px]"
          />
        </div>
      </section>

      <section className="mx-auto max-w-6xl border-t border-fd-border px-6 py-12">
        <div className="flex flex-wrap items-baseline justify-between gap-3">
          <h2 className="text-2xl font-semibold tracking-tight">From query to application</h2>
          <Link className={link} href="/docs/recipes">
            All recipes →
          </Link>
        </div>
        <div className="my-7 grid gap-4 md:grid-cols-3">
          {recipes.map(([slug, title, clause]) => (
            <Link
              key={slug}
              href={`/docs/recipes/${slug}`}
              className="rounded-xl border border-fd-border p-6 hover:bg-fd-accent/40"
            >
              <span className="font-mono text-xs text-fd-muted-foreground">{clause}</span>
              <h3 className="mt-4 text-balance text-lg font-semibold">{title}&nbsp;→</h3>
            </Link>
          ))}
        </div>
        <p className="text-sm leading-6 text-fd-muted-foreground">
          <Link className={link} href="/docs/releases">
            Quarry {docsRelease.version}
          </Link>{" "}
          {docsRelease.published ? "is available on npm." : "is a release preview."} Explore the{" "}
          <Link className={link} href="/docs/guides/diagnostics">
            SQL checker
          </Link>
          ,{" "}
          <Link className={link} href="/docs/guides/oxlint">
            Oxlint rule
          </Link>{" "}
          and
          <Link className={link} href="/docs/guides/effect">
            {" "}
            Effect bindings
          </Link>
          .
        </p>
      </section>
    </main>
  );
}
