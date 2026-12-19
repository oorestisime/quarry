"use client";

import { useState, type ReactNode } from "react";

export function BuilderExample({ labels, children }: { labels: string[]; children: ReactNode[] }) {
  const [selected, setSelected] = useState(0);
  return (
    <div className="min-w-0 overflow-hidden rounded-xl border border-fd-border bg-fd-background shadow-lg shadow-black/5">
      <div
        role="group"
        aria-label="View the query in TypeScript or SQL"
        className="flex items-center gap-1 border-b border-fd-border p-3 text-sm"
      >
        {labels.map((label, index) => (
          <button
            key={label}
            aria-pressed={selected === index}
            className="cursor-pointer rounded-md px-3 py-1.5 font-medium hover:bg-fd-accent aria-pressed:bg-[#ffd322] aria-pressed:text-black"
            onClick={() => setSelected(index)}
          >
            {label}
          </button>
        ))}
        <span className="ms-auto me-2 hidden font-mono text-xs text-fd-muted-foreground sm:inline">
          {selected === 0 ? "events.ts" : "events.sql"}
        </span>
      </div>
      <div aria-live="polite" className="grid">
        {children.map((view, index) => (
          <div
            key={labels[index]}
            className={`col-start-1 row-start-1 min-w-0 ${selected === index ? "" : "invisible"}`}
          >
            {view}
          </div>
        ))}
      </div>
    </div>
  );
}
