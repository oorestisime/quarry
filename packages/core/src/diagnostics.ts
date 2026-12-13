import type { SelectQueryNode } from "./ast/query";
import type { ClickHouseSettings } from "./client";
import type { CompiledQuery } from "./compiler/query-compiler";
import { inspect, type Diagnostic } from "./diagnostics/inspect";
import { catalog, type DiagnosticSchema } from "./diagnostics/schema";
import { resultSettings } from "./query/result-settings";

export type { Diagnostic } from "./diagnostics/inspect";
export type { DiagnosticSchema } from "./diagnostics/schema";

export interface CheckerOptions {
  /** Current CREATE TABLE statements, not migration history. */
  ddl?: string;
  /** Snapshot generated alongside DB types by `quarry introspect --schema`. */
  schema?: DiagnosticSchema;
  /** Known request settings. SQL SETTINGS clauses take precedence. */
  settings?: ClickHouseSettings;
}

export interface QueryChecker {
  /** Check SELECT statements without executing them. Bindings stay separate from SQL. */
  checkSql(sql: string, params?: Readonly<Record<string, unknown>>): Diagnostic[];
  /** Check a Quarry SELECT with the same result settings as execute(). */
  checkQuery(builder: { toAST(): SelectQueryNode; toSQL(): CompiledQuery }): Diagnostic[];
}

/** Parse the schema once. Invalid input throws rather than returning a clean result. */
export function createChecker({ ddl, schema, settings }: CheckerOptions = {}): QueryChecker {
  const tables = catalog(ddl, schema);
  return {
    checkSql(sql, params) {
      return inspect(sql, tables, settings, params);
    },
    checkQuery(builder) {
      const effective = resultSettings(builder.toAST(), settings);
      const { query, params } = builder.toSQL();
      const findings = inspect(query, tables, effective, params);
      for (const finding of findings) {
        switch (finding.rule) {
          case "default-filled-left-join":
          case "count-default-join":
            finding.message += " In Quarry use .leftJoinNullable() for nullable scalar results.";
            break;
          case "outer-join-collection":
          case "nullable-join-payload":
            finding.message += " In Quarry use .leftAntiJoin() for missing matches.";
            break;
        }
      }
      return findings;
    },
  };
}
