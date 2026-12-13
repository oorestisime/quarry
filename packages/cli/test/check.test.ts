import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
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

  it("checks linked SQL files and reports broken links as unchecked", () => {
    const directory = mkdtempSync(join(tmpdir(), "quarry-links-"));
    try {
      const link = join(directory, "link.sql");
      writeFileSync(join(directory, "shared"), "SELECT count(id=1) FROM events");
      symlinkSync("shared", link);
      symlinkSync("missing", join(directory, "broken.sql"));
      const result = check([directory, "--json"]);
      expect(result.status).toBe(2);
      expect(JSON.parse(result.stdout)).toMatchObject([
        { error: expect.any(String) },
        { file: link, findings: [{ rule: "count-predicate" }] },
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

  it("does not silently drop schema flags before the command", () => {
    const entry = fileURLToPath(new URL("../src/index.ts", import.meta.url));
    const result = spawnSync(
      process.execPath,
      ["--import", "tsx", entry, "--schema=missing.json", "check", "-"],
      { input: "SELECT 1", encoding: "utf8" },
    );
    expect(result.status).not.toBe(0);
    expect(result.stderr).toMatch(/Place options after/);
  });

  it("rejects corrupt snapshots without printing their contents", () => {
    const directory = mkdtempSync(join(tmpdir(), "quarry-schema-"));
    try {
      const path = join(directory, "schema.json");
      writeFileSync(path, "private-value");
      const result = check(["--json", "--schema", path, "-"], "SELECT 1");
      expect(result.status).toBe(2);
      expect(JSON.parse(result.stdout)).toMatchObject([
        { error: expect.stringContaining("Invalid schema JSON") },
      ]);
      expect(result.stdout + result.stderr).not.toContain("private-value");
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
