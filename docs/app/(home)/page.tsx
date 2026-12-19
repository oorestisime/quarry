import Link from "next/link";
import { createChecker } from "quarry/diagnostics";
import { HighlightedCode } from "@/components/highlighted-code";
import { docsRelease } from "@/lib/release";
import { BuilderExample } from "./builder-example";
import { SqlCheck } from "./sql-check";

export const metadata = { alternates: { canonical: "/" } };

const example = `SELECT count(event_type = 'purchase')
FROM events
WHERE tenant_id = 1`;

const views = [
  {
    label: "TypeScript",
    language: "typescript",
    code: `// Latest event per user
const rows = await db.selectFrom("events")
  .prewhere("tenant_id", "=", tenantId)
  .select("user_id", "event_type", "created_at")
  .orderBy("user_id")
  .orderBy("created_at", "desc")
  .orderBy("event_type")
  .limitBy(1, "user_id")
  .execute();`,
    caption: "Inferred result",
    detail: "{ user_id: string; event_type: string; created_at: string }[]",
  },
  {
    label: "Generated SQL",
    language: "sql",
    code: `SELECT
  user_id,
  event_type,
  created_at
FROM events
PREWHERE tenant_id = {p0:Int64}
ORDER BY
  user_id ASC,
  created_at DESC,
  event_type ASC
LIMIT 1 BY user_id`,
    caption: "Bound parameters for tenant 1",
    detail: "{ p0: 1 }",
  },
] as const;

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
      <section
        id="typescript"
        className="mx-auto grid max-w-6xl items-center gap-10 px-6 py-12 md:py-20 lg:grid-cols-2 lg:gap-12"
      >
        <div>
          <p className={eyebrow}>Quarry · npm install quarry</p>
          <h1 className="mt-5 text-balance text-4xl font-semibold leading-[1.06] tracking-[-0.045em] sm:text-6xl">
            A ClickHouse query builder for TypeScript.
          </h1>
          <p className="mt-6 max-w-lg text-lg leading-relaxed text-fd-muted-foreground">
            Keep your <code>@clickhouse/client</code>. Compose filters, use native clauses like{" "}
            <code>PREWHERE</code> and <code>LIMIT BY</code>, and let TypeScript infer the rows from
            your selections.
          </p>
          <div className="my-7 flex flex-wrap gap-2 text-sm sm:gap-3 sm:text-base">
            <Link
              href="/playground"
              className="rounded-lg bg-fd-foreground px-3 py-3 font-medium text-fd-background hover:opacity-85 sm:px-5"
            >
              Try the builder →
            </Link>
            <Link
              href="/docs/guides/getting-started"
              className="rounded-lg border border-fd-border px-3 py-3 font-medium hover:bg-fd-accent sm:px-5"
            >
              Run the quickstart
            </Link>
          </div>
          <p className="text-sm leading-6 text-fd-muted-foreground">
            <Link className={link} href="/docs/guides/existing-project">
              Port one query
            </Link>
            {" · "}
            <Link className={link} href="/docs/concepts/choosing-quarry">
              Compare builders
            </Link>
            {" · "}
            <a className={link} href="https://github.com/oorestisime/quarry">
              Star on GitHub
            </a>
          </p>
        </div>
        <BuilderExample labels={views.map(({ label }) => label)}>
          {views.map(({ language, code, caption, detail }) => (
            <div key={language} className="flex h-full flex-col">
              <HighlightedCode
                language={language}
                code={code}
                className="flex-1 whitespace-pre-wrap break-words p-4 text-xs leading-6 sm:p-5 sm:text-[14px]"
              />
              <div className="border-t border-fd-border bg-fd-muted/40 px-5 py-4">
                <p className={eyebrow}>{caption}</p>
                <code className="mt-2 block text-xs sm:text-[13px]">{detail}</code>
              </div>
            </div>
          ))}
        </BuilderExample>
      </section>

      <section className="border-y border-fd-border bg-fd-muted/30">
        <div className="mx-auto grid max-w-6xl gap-10 px-6 py-12 md:grid-cols-2 lg:gap-16">
          <div>
            <p className={eyebrow}>Schema introspection</p>
            <h2 className="mt-3 text-2xl font-semibold tracking-tight">
              Start with your own tables.
            </h2>
            <p className="my-4 leading-relaxed text-fd-muted-foreground">
              Describe one table with a TypeScript interface or generate your types from ClickHouse.
              Rename a selected column and TypeScript points to the code that still reads the old
              name.
            </p>
            <Link className={link} href="/docs/guides/introspection">
              Generate types →
            </Link>
          </div>
          <div>
            <p className={eyebrow}>SQL and parameters</p>
            <h2 className="mt-3 text-2xl font-semibold tracking-tight">
              See what goes to ClickHouse.
            </h2>
            <p className="my-4 leading-relaxed text-fd-muted-foreground">
              Inspect the query with <code>toSQL()</code>. Values travel separately as typed
              parameters. Add a filter and inspect how the SQL and bindings change.
            </p>
            <Link className={link} href="/docs/recipes/optional-filters">
              Compose optional filters →
            </Link>
          </div>
        </div>
      </section>

      <section className="mx-auto grid max-w-6xl scroll-mt-14 items-center gap-10 px-6 py-16 lg:grid-cols-2 lg:gap-16">
        <div>
          <p className={eyebrow}>Optional SQL diagnostics</p>
          <h2 className="mt-4 text-3xl font-semibold tracking-tight sm:text-4xl">
            Check SQL before you run it.
          </h2>
          <p className="mt-5 leading-relaxed text-fd-muted-foreground">
            In the{" "}
            <Link className={link} href="/docs/guides/getting-started">
              sample data
            </Link>
            , tenant 1 has two signups and two purchases. This SQL counts every non-null comparison,
            including both false results. It reports four.
          </p>
          <p className="my-5 leading-relaxed text-fd-muted-foreground">
            Try the fix or paste a SELECT. Quarry checks the SQL in your browser without running it.
            The same checks work on SQL files and typed queries.
          </p>
          <div className="flex flex-wrap gap-5">
            <Link className={link} href="/docs/guides/diagnostics">
              Check SQL in CI →
            </Link>
          </div>
        </div>
        <SqlCheck example={example} initial={initial} />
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
