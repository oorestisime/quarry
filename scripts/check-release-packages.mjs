import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createClient } from "@clickhouse/client";
import { GenericContainer, Wait } from "testcontainers";

const root = fileURLToPath(new URL("../", import.meta.url));
const temporary = await mkdtemp(join(tmpdir(), "quarry-release-"));
const run = (command, args) =>
  execFileSync(command, args, { cwd: temporary, stdio: "inherit", timeout: 120_000 });
let container;
let client;
try {
  const tarballs = [];
  const versions = [];
  for (const name of ["core", "cli"]) {
    const directory = join(root, "packages", name);
    const manifest = JSON.parse(await readFile(join(directory, "package.json"), "utf8"));
    versions.push(manifest.version);
    const [packed] = JSON.parse(
      execFileSync("npm", ["pack", "--ignore-scripts", "--json", "--pack-destination", temporary], {
        cwd: directory,
        encoding: "utf8",
        timeout: 120_000,
      }),
    );
    tarballs.push(join(temporary, packed.filename));
  }
  await writeFile(
    join(temporary, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  run("npm", ["install", "--ignore-scripts", "--no-audit", "--no-fund", ...tarballs]);
  for (const [index, name] of ["quarry", "@oorestisime/quarry-cli"].entries()) {
    const installed = JSON.parse(
      await readFile(join(temporary, "node_modules", name, "package.json"), "utf8"),
    );
    assert.equal(installed.version, versions[index]);
  }
  const executable = join(temporary, "node_modules/.bin/quarry");
  run(executable, ["introspect", "--help"]);
  const clean = execFileSync(executable, ["check", "--json", "-"], {
    cwd: temporary,
    input: "SELECT countIf(id > 0) FROM events",
    encoding: "utf8",
  });
  assert.deepEqual(JSON.parse(clean), [{ file: "-", findings: [] }]);

  container = await new GenericContainer(
    process.env.CLICKHOUSE_IMAGE ?? "clickhouse/clickhouse-server:25.8",
  )
    .withEnvironment({ CLICKHOUSE_USER: "test", CLICKHOUSE_PASSWORD: "test" })
    .withExposedPorts(8123)
    .withWaitStrategy(Wait.forHttp("/ping", 8123))
    .withStartupTimeout(120_000)
    .start();
  const connection = {
    url: `http://${container.getHost()}:${container.getMappedPort(8123)}`,
    username: "test",
    password: "test",
  };
  client = createClient(connection);
  await client.command({
    query: `CREATE TABLE events (
      id UInt32,
      user_id UInt64,
      label String DEFAULT 'default',
      doubled UInt32 MATERIALIZED id * 2,
      alias_id UInt32 ALIAS id
    ) ENGINE = Memory`,
  });
  await client.command({
    query: `CREATE TABLE versions (
      tenant UInt32, id UInt32, revision UInt32, note Nullable(String),
      tags Array(String), label String DEFAULT 'private-literal'
    ) ENGINE=ReplacingMergeTree(revision) ORDER BY (tenant,id)`,
  });
  await writeFile(
    join(temporary, "quarry.introspect.json"),
    JSON.stringify({
      url: connection.url,
      user: connection.username,
      password: connection.password,
      database: "default",
      out: "db.ts",
    }),
  );
  const introspect = ["introspect", "--config", "quarry.introspect.json"];
  await writeFile(join(temporary, "db.ts"), "existing schema");
  assert.throws(
    () => execFileSync(executable, [...introspect, "--check"], { cwd: temporary, stdio: "pipe" }),
    /Unknown introspect option: --check/,
  );
  assert.equal(await readFile(join(temporary, "db.ts"), "utf8"), "existing schema");
  run(executable, [...introspect, "-d", "default", "--include-pattern", "^events$"]);
  const schema = await readFile(join(temporary, "db.ts"), "utf8");
  assert.match(schema, /Generated</);
  assert.match(schema, /GeneratedAlways</);

  run(executable, [
    "introspect",
    "--config",
    "quarry.introspect.json",
    "--schema",
    "schema.json",
    "--out",
    "analytics.ts",
  ]);
  const snapshot = await readFile(join(temporary, "schema.json"), "utf8");
  assert.doesNotMatch(snapshot, /private-literal|password|http:\/\//);
  const checked = spawnSync(executable, ["check", "--json", "--schema", "schema.json", "-"], {
    cwd: temporary,
    encoding: "utf8",
    input: `SELECT id FROM default.versions FINAL PREWHERE revision=1;
            SELECT id FROM versions FINAL PREWHERE tenant=1;
            SELECT tags[2] IS NULL FROM versions;`,
  });
  assert.equal(checked.status, 1, checked.stderr || checked.stdout);
  assert.deepEqual(
    JSON.parse(checked.stdout)[0].findings.map((hit) => hit.rule),
    ["prewhere-before-final", "array-missing-default"],
  );
  await writeFile(
    join(temporary, "consumer.ts"),
    `import { createClickHouseDB, type InferResult } from "quarry";
import { createChecker, type Diagnostic } from "quarry/diagnostics";
import type { DB } from "./db.js";
import type { DB as Analytics } from "./analytics.js";
export const db = createClickHouseDB<DB>();
const analytics = createClickHouseDB<Analytics>();
export const findings: Diagnostic[] = createChecker({ schema: ${snapshot} })
  .checkQuery(analytics.selectFrom("events as e").leftJoin("versions as r", "e.id", "r.id").select("e.id").whereNull("r.id"));
export const insert = db.insertInto("events").values([{ id: 2, user_id: "9007199254740993" }]);
export const query = db.selectFrom("events").select("id", "user_id", "label", "doubled", "alias_id").orderBy("id");
const matches = db.predicate("events as e", eb => eb.cmp("e.id", "=", 2));
// The label binds before the predicate in WHERE and after it in countIf.
const events = db.selectFrom("events as e").where("e.label", "=", "default");
export const filtered = events.select("e.id").where(matches);
export const counts = events.selectExpr(eb => [eb.fn.countIf(matches(eb)).as("matches")]);
function invalidPredicate() {
  // @ts-expect-error the predicate requires alias e
  db.selectFrom("events").where(matches);
  // @ts-expect-error an arbitrary UInt32 is not a condition
  db.predicate("events as e", eb => eb.ref("e.id"));
}
const expected: InferResult<typeof query> = { id: 2, user_id: "9007199254740993", label: "default", doubled: 4, alias_id: 2 };
function invalidGeneratedInsert() {
  // @ts-expect-error server-generated columns cannot be supplied
  db.insertInto("events").values([{ id: 2, user_id: "1", doubled: 4 }]);
}
function invalidResult() {
  // @ts-expect-error UInt64 results must preserve their string representation
  const invalid: InferResult<typeof query> = { ...expected, user_id: 9007199254740993 };
}
`,
  );
  await writeFile(
    join(temporary, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        strict: true,
        skipLibCheck: false,
        target: "ES2022",
        module: "NodeNext",
        moduleResolution: "NodeNext",
        types: [],
        outDir: "dist",
      },
      files: ["consumer.ts", "db.ts"],
    }),
  );
  for (const compiler of [
    "docs/node_modules/typescript/bin/tsc",
    "node_modules/typescript/bin/tsc",
    "node_modules/typescript-native/bin/tsc",
  ]) {
    run(process.execPath, [join(root, compiler), "-p", "tsconfig.json", "--noEmit"]);
  }
  run(process.execPath, [join(root, "node_modules/typescript/bin/tsc"), "-p", "tsconfig.json"]);
  await writeFile(
    join(temporary, "runtime.mjs"),
    `import assert from "node:assert/strict";
import { createClient } from "@clickhouse/client";
import { insert, query, findings, filtered, counts } from "./dist/consumer.js";
assert.deepEqual(findings.map(hit => hit.rule), ["default-filled-left-join"]);
const client = createClient(${JSON.stringify(connection)});
try {
  await insert.execute({ client });
  assert.deepEqual(await query.executeTakeFirstOrThrow({ client }), {
    id: 2, user_id: "9007199254740993", label: "default", doubled: 4, alias_id: 2,
  });
  await client.command({ query: "INSERT INTO events (id, user_id) VALUES (1, 1)" });
  assert.deepEqual(filtered.toSQL().params, { p0: "default", p1: 2 });
  assert.deepEqual(counts.toSQL().params, { p0: 2, p1: "default" });
  assert.deepEqual(await filtered.execute({ client }), [{ id: 2 }]);
  assert.deepEqual(await counts.execute({ client }), [{ matches: "1" }]);
} finally { await client.close(); }
`,
  );
  run(process.execPath, ["runtime.mjs"]);
  console.log(
    `Core ${versions[0]} / CLI ${versions[1]}: fresh installation, generated schema on TS 5.9/6/7, ClickHouse insert/select and reusable predicates passed.`,
  );
} finally {
  try {
    await client?.close();
  } finally {
    try {
      await container?.stop();
    } finally {
      await rm(temporary, { recursive: true, force: true });
    }
  }
}
