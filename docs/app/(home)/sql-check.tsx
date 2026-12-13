"use client";

import { useState } from "react";
import type { Diagnostic } from "quarry/diagnostics";

export function SqlCheck({ example, initial }: { example: string; initial: Diagnostic[] }) {
  const [sql, setSql] = useState(example);
  const [findings, setFindings] = useState<Diagnostic[] | null>(initial);
  const [error, setError] = useState("");
  const [checking, setChecking] = useState(false);
  const fixed = example.replace("count(", "countIf(");

  function edit(value: string) {
    setSql(value);
    setError("");
    setFindings(value === example ? initial : null);
  }

  async function check(value: string) {
    edit(value);
    setChecking(true);
    try {
      // Only download the ClickHouse parser when someone runs a check.
      const { createChecker } = await import("quarry/diagnostics");
      setFindings(createChecker().checkSql(value));
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not check this input.");
    } finally {
      setChecking(false);
    }
  }

  return (
    <section
      id="check"
      aria-label="Try the SQL checker"
      className="min-w-0 scroll-mt-24 overflow-hidden rounded-xl border border-fd-border bg-fd-background shadow-lg shadow-black/5"
    >
      <div className="flex items-center justify-between border-b border-fd-border px-5 py-3 text-sm">
        <label htmlFor="query" className="font-mono font-medium">
          purchases.sql
        </label>
        <button
          type="button"
          disabled={checking || sql === example}
          className="cursor-pointer text-fd-muted-foreground enabled:hover:underline disabled:cursor-default disabled:opacity-50"
          onClick={() => edit(example)}
        >
          Reset example
        </button>
      </div>
      <div className="bg-[#1d1d1b] p-5 text-[#faf9ef]">
        <textarea
          id="query"
          value={sql}
          readOnly={checking}
          rows={4}
          spellCheck={false}
          autoCapitalize="off"
          autoCorrect="off"
          onChange={(event) => edit(event.target.value)}
          className="block min-h-28 w-full resize-y rounded-sm font-mono text-base leading-7 outline-offset-4 focus-visible:outline-2 focus-visible:outline-[#ffd322] sm:text-[15px]"
        />
        <div className="mt-4 flex flex-wrap items-center justify-between gap-3">
          <span className="text-xs text-stone-300">Local only · No execution</span>
          <button
            type="button"
            disabled={checking || !sql.trim()}
            onClick={() => check(sql)}
            className="cursor-pointer rounded-md bg-[#ffd322] px-4 py-2 text-sm font-semibold text-black hover:bg-[#ffdf5a] disabled:opacity-60"
          >
            {checking ? "Checking…" : "Check SQL"}
          </button>
        </div>
      </div>
      <div role="status" aria-live="polite" className="space-y-4 p-5 text-sm leading-6">
        {error ? (
          <p>
            <strong>Unchecked.</strong> {error}
          </p>
        ) : findings === null ? (
          <p>{checking ? "Checking SQL…" : "Run the check to see findings for your edited SQL."}</p>
        ) : findings.length === 0 ? (
          <p>
            <strong>No warnings.</strong>{" "}
            {sql === fixed
              ? "On the sample data, countIf returns 2 purchases."
              : "Checked supported patterns without schema metadata."}
          </p>
        ) : (
          findings.map(({ rule, severity, line, column, message, docs }, i) => (
            <div key={i}>
              <div className="mb-1 flex flex-wrap items-baseline gap-x-3 font-mono text-xs">
                <span className="font-semibold uppercase text-fd-primary">{severity}</span>
                <a className="underline underline-offset-4" href={docs}>
                  {rule}
                </a>
                <span className="text-fd-muted-foreground">
                  {line}:{column}
                </span>
              </div>
              <p>{message}</p>
            </div>
          ))
        )}
        {sql === example && !error && (
          <button
            type="button"
            disabled={checking}
            className="cursor-pointer font-semibold underline underline-offset-4"
            onClick={() => check(fixed)}
          >
            Use countIf and recheck <span aria-hidden="true">→</span>
          </button>
        )}
      </div>
    </section>
  );
}
