import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { defineCommand } from "citty";
import { createChecker, type Diagnostic } from "../../core/src/diagnostics";

const options = {
  ddl: { type: "string", description: "File of current CREATE TABLE statements." },
  schema: { type: "string", description: "JSON snapshot from quarry introspect --schema." },
  "join-use-nulls": { type: "string", description: "Known join_use_nulls setting (0 or 1)." },
  "transform-null-in": { type: "string", description: "Known transform_null_in setting (0 or 1)." },
  final: { type: "string", description: "Known final setting (0 or 1)." },
  "apply-prewhere-after-final": {
    type: "string",
    description: "Known apply_prewhere_after_final setting (0 or 1).",
  },
  "least-greatest-legacy-null-behavior": {
    type: "string",
    description: "Known least_greatest_legacy_null_behavior setting (0 or 1).",
  },
  advice: { type: "boolean", description: "Include suggestions that depend on intent." },
  json: { type: "boolean", description: "Write per-file findings and errors as JSON." },
} as const;

interface FileResult {
  file: string;
  findings: Diagnostic[];
  error?: string;
}

function message(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function files(paths: string[], ddl?: string): string[] {
  if (!paths.length && !process.stdin.isTTY) return ["-"];
  const inputs = new Set<string>();
  for (const path of paths) {
    if (path === "-" || !statSync(path, { throwIfNoEntry: false })?.isDirectory()) {
      inputs.add(path);
      continue;
    }
    const matches = readdirSync(path, { recursive: true, withFileTypes: true })
      .filter((entry) => (entry.isFile() || entry.isSymbolicLink()) && entry.name.endsWith(".sql"))
      .map((entry) => join(entry.parentPath, entry.name))
      .filter((file) => !ddl || resolve(file) !== resolve(ddl))
      .sort();
    if (!matches.length) throw new Error(`No .sql queries in ${path}.`);
    for (const file of matches) inputs.add(file);
  }
  if (!inputs.size) throw new Error("Provide SQL files, a directory, or '-' for stdin.");
  return [...inputs];
}

function check(rawArgs: string[]): FileResult[] {
  // citty builds the help page but accepts unknown flags. A misspelled setting
  // must not silently disable the corresponding rules.
  if (process.argv[2] !== "check") throw new Error("Place options after the check command.");
  const { values, positionals } = parseArgs({ args: rawArgs, options, allowPositionals: true });
  const { ddl, schema, advice, json: _json, ...flags } = values;
  if (schema !== undefined && ddl !== undefined)
    throw new Error("Choose either --schema or --ddl.");
  const settings: Record<string, number> = {};
  for (const [key, value] of Object.entries(flags)) {
    if (value !== "0" && value !== "1") throw new Error(`--${key} needs 0 or 1.`);
    settings[key.replaceAll("-", "_")] = Number(value);
  }
  const snapshot = schema === undefined ? undefined : readFileSync(schema, "utf8");
  let metadata;
  if (snapshot !== undefined) {
    try {
      metadata = JSON.parse(snapshot);
    } catch {
      // Node's SyntaxError can include file contents. Don't copy them into CI logs.
      throw new Error(`Invalid schema JSON in ${schema}. Use a snapshot from quarry introspect.`);
    }
  }
  const checker = createChecker({
    ddl: ddl === undefined ? undefined : readFileSync(ddl, "utf8"),
    schema: metadata,
    settings,
  });
  return files(positionals, ddl).map((file) => {
    try {
      if (file !== "-" && !statSync(file).isFile()) throw new Error("Expected a regular SQL file.");
      const sql = readFileSync(file === "-" ? 0 : file, "utf8");
      const findings = checker.checkSql(sql).filter((hit) => advice || hit.severity === "warning");
      return { file, findings };
    } catch (error) {
      return { file, findings: [], error: message(error) };
    }
  });
}

export const checkCommand = defineCommand({
  meta: {
    name: "check",
    description:
      "Check ClickHouse SELECTs offline. Pass files, directories (.sql), or '-' for stdin.",
  },
  args: options,
  run({ rawArgs, args }) {
    let results: FileResult[];
    try {
      results = check(rawArgs);
    } catch (error) {
      results = [{ file: "quarry check", findings: [], error: message(error) }];
    }
    if (results.some((result) => result.error)) process.exitCode = 2;
    else if (results.some((result) => result.findings.some((hit) => hit.severity === "warning")))
      process.exitCode = 1;
    if (args.json) {
      console.log(JSON.stringify(results));
      return;
    }
    for (const { file, findings, error } of results) {
      if (error) console.error(`${file}: unchecked: ${error}`);
      for (const { line, column, severity, rule, message, docs } of findings) {
        console.log(`${file}:${line}:${column} ${severity} ${rule}: ${message}\n  ${docs}`);
      }
    }
    const checked = results.filter((result) => !result.error);
    if (checked.length) {
      const total = checked.reduce((sum, result) => sum + result.findings.length, 0);
      console.log(
        `Checked ${checked.length} input(s), ${total} finding(s).${args.ddl || args.schema ? "" : " Schema checks skipped without --schema or --ddl."}`,
      );
    }
  },
});
