import { execFileSync, spawnSync } from "node:child_process";
import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { resolve, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const compilers = {
  5.9: "docs/node_modules/typescript/bin/tsc",
  6: "node_modules/typescript/bin/tsc",
  7: "node_modules/typescript-native/bin/tsc",
};
const version = process.argv[2] ?? "6";
if (!compilers[version]) throw new Error("Choose compiler 5.9, 6, or 7.");
const temporary = await mkdtemp(join(tmpdir(), "quarry-package-"));
try {
  if (
    (await readFile(join(root, "README.md"), "utf8")) !==
    (await readFile(join(root, "packages/core/README.md"), "utf8"))
  )
    throw new Error("Root and published READMEs must match.");
  const packed = JSON.parse(
    execFileSync("npm", ["pack", "--ignore-scripts", "--json", "--pack-destination", temporary], {
      cwd: join(root, "packages/core"),
      encoding: "utf8",
      stdio: ["ignore", "pipe", "inherit"],
    }),
  )[0];
  for (const required of [
    "dist/index.mjs",
    "dist/index.d.mts",
    "dist/effect.mjs",
    "dist/effect.d.mts",
    "dist/index.d.mts.map",
    "src/index.ts",
    "README.md",
    "LICENSE",
  ]) {
    if (!packed.files.some((file) => file.path === required))
      throw new Error(`Package is missing ${required}`);
  }
  await writeFile(
    join(temporary, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  execFileSync(
    "npm",
    ["install", "--ignore-scripts", "--no-audit", "--no-fund", join(temporary, packed.filename)],
    { cwd: temporary, stdio: "inherit" },
  );
  const testDirectory = join(root, "packages/core/test");
  if (version === "6") {
    await writeFile(
      join(temporary, ".oxlintrc.json"),
      JSON.stringify({
        jsPlugins: ["quarry/oxlint"],
        rules: { "quarry/no-discarded-query": "error" },
      }),
    );
    await writeFile(
      join(temporary, "probe.ts"),
      `import {createClickHouseDB} from "quarry";
const query = createClickHouseDB().selectFrom("events");
query.limit(1);`,
    );
    const lint = spawnSync(join(root, "node_modules/.bin/oxlint"), ["-f", "json", "probe.ts"], {
      cwd: temporary,
      encoding: "utf8",
    });
    assert.equal(lint.status, 1, lint.stderr || lint.stdout);
    assert.equal(JSON.parse(lint.stdout).diagnostics[0].code, "quarry(no-discarded-query)");
  }
  const consumerFiles = (await readdir(testDirectory))
    .filter((name) => name.endsWith(".typecheck.ts"))
    .sort();
  for (const name of consumerFiles) {
    const source = await readFile(join(testDirectory, name), "utf8");
    await writeFile(join(temporary, name), source.replace('from "../src"', 'from "quarry"'));
  }
  for (const [module, moduleResolution] of [
    ["NodeNext", "NodeNext"],
    ["ESNext", "Bundler"],
  ]) {
    await writeFile(
      join(temporary, "tsconfig.json"),
      JSON.stringify({
        compilerOptions: {
          strict: true,
          noEmit: true,
          skipLibCheck: false,
          target: "ES2022",
          module,
          moduleResolution,
          types: [],
        },
        files: consumerFiles,
      }),
    );
    execFileSync(
      process.execPath,
      [resolve(root, compilers[version]), "-p", join(temporary, "tsconfig.json")],
      { stdio: "inherit" },
    );
  }
  await writeFile(
    join(temporary, "runtime.mjs"),
    `import {createClickHouseDB,sql} from "quarry";
const query=createClickHouseDB().selectFrom("events").select(sql\`\${42}\`.as("value")).toSQL();
if(query.params.p0!==42) throw new Error("Packed runtime parameter binding failed");`,
  );
  execFileSync(process.execPath, [join(temporary, "runtime.mjs")], { stdio: "inherit" });
  // Keep the root consumer above free of Effect. Unit tests use Effect 4;
  // also exercise the published subpath against Effect 3 in a fresh install.
  execFileSync("npm", ["install", "--ignore-scripts", "--no-audit", "--no-fund", "effect@3.22.6"], {
    cwd: temporary,
    stdio: "inherit",
  });
  await writeFile(
    join(temporary, "binding.mts"),
    `
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import { createClickHouseDB } from "quarry";
import * as Q from "quarry/effect";
const query = createClickHouseDB<{ users: { id: number; name: string | null } }>()
  .selectFrom("users").select("name");
const rows: Stream.Stream<{ name: string | null }, Q.QuarryError> = Q.stream(query);
const first: Effect.Effect<{ name: string | null } | undefined, Q.QuarryError> = Q.executeTakeFirst(query);
// @ts-expect-error the selected field is nullable
const invalid: Effect.Effect<{ name: string }[], Q.QuarryError> = Q.execute(query);
const error = await Effect.runPromise(Effect.flip(Stream.runDrain(rows)));
if (!(error instanceof Q.QuarryError) || error.operation !== "stream") throw error;
// Effect 3 waits for iterator.return() even during a pending pull.
let started!: (signal: AbortSignal) => void;
const pending = new Promise<AbortSignal>(resolve => { started = resolve; });
const stream = Q.stream(query, { client: {
  query({abort_signal}) {
    started(abort_signal!);
    return new Promise<never>(() => {});
  }
}});
const fiber = Effect.runFork(Stream.runDrain(stream));
const signal = await pending;
await Effect.runPromise(Fiber.interrupt(fiber));
if (!signal.aborted) throw new Error("Pending stream was not interrupted");
`,
  );
  await writeFile(
    join(temporary, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: { strict: true, target: "ES2022", module: "NodeNext", types: [] },
      files: ["binding.mts"],
    }),
  );
  execFileSync(process.execPath, [resolve(root, compilers[version]), "-p", temporary], {
    stdio: "inherit",
  });
  execFileSync(process.execPath, [join(temporary, "binding.mjs")], {
    stdio: "inherit",
    timeout: 15000,
  });
  const mapPath = join(temporary, "node_modules/quarry/dist/index.d.mts.map");
  const map = JSON.parse(await readFile(mapPath, "utf8"));
  for (const sourcePath of map.sources) {
    await readFile(resolve(mapPath, "..", map.sourceRoot ?? "", sourcePath));
  }
  if (version !== "7") {
    execFileSync(
      process.execPath,
      [
        join(root, "scripts/check-editor.mjs"),
        join(temporary, "node_modules/quarry/dist/index.mjs"),
        resolve(root, compilers[version], "../../lib/typescript.js"),
      ],
      { stdio: ["ignore", "pipe", "inherit"] },
    );
    console.log(`TypeScript ${version}: editor completions and nullable result hover passed.`);
  }
  console.log(
    `Packed package: TypeScript ${version}, NodeNext, Bundler, runtime imports, and declaration maps passed.`,
  );
} finally {
  await rm(temporary, { recursive: true, force: true });
}
