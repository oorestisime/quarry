import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

function check(args: string[], input = "") {
  const entry = fileURLToPath(new URL("../src/index.ts", import.meta.url));
  return spawnSync(process.execPath, ["--import", "tsx", entry, "check", ...args], {
    input,
    encoding: "utf8",
  });
}

describe("quarry check", () => {
  it("reports a warning on stdin with a source position and a fix", () => {
    const result = check(["-"], "SELECT count(status='active') FROM users");
    expect(result.status).toBe(1);
    expect(result.stdout).toContain("-:1:8 warning count-predicate");
    expect(result.stdout).toContain("countIf");
    expect(result.stdout).toContain("Schema checks skipped");
  });

  it("filters advice without making it fail CI", () => {
    const sql = "SELECT * FROM users LIMIT 1 BY tenant";
    const hidden = check(["--json"], sql);
    expect(hidden.status).toBe(0);
    expect(JSON.parse(hidden.stdout)).toEqual([{ file: "-", findings: [] }]);
    const shown = check(["--json", "--advice"], sql);
    expect(shown.status).toBe(0);
    expect(JSON.parse(shown.stdout)).toMatchObject([
      { findings: [{ severity: "advice", rule: "unordered-limit-by" }] },
    ]);
  });

  it("checks other files after a parse error and excludes the schema from a directory", () => {
    const directory = mkdtempSync(join(tmpdir(), "quarry-check-"));
    try {
      const schema = join(directory, "schema.sql");
      const invalid = join(directory, "bad.sql");
      const query = join(directory, "nested", "query.sql");
      mkdirSync(join(directory, "nested"));
      writeFileSync(schema, "CREATE TABLE users (id UInt32) ENGINE=Memory");
      writeFileSync(invalid, "SELECT 'private-value' FROM (");
      writeFileSync(
        query,
        "SELECT e.id FROM events e LEFT JOIN users u ON e.id=u.id WHERE u.id IS NULL",
      );
      const result = check([directory, "--json", "--ddl", schema, "--join-use-nulls", "0"]);
      expect(result.status).toBe(2);
      expect(result.stdout).not.toContain("private-value");
      expect(JSON.parse(result.stdout)).toMatchObject([
        { file: invalid, error: expect.stringContaining("parse SQL"), findings: [] },
        { file: query, findings: [{ rule: "default-filled-left-join" }] },
      ]);
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it.each(["--join-use-null=1", "--join-use-nulls=2", "--ddl"])("rejects %s", (flag) => {
    const result = check(["--json", flag], "SELECT 1");
    expect(result.status).toBe(2);
    expect(JSON.parse(result.stdout)).toMatchObject([{ error: expect.any(String) }]);
  });
});
