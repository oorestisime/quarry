import { defineConfig } from "tsdown";

export default defineConfig({
  clean: true,
  dts: { sourcemap: true },
  entry: ["src/index.ts", "src/effect.ts", "src/diagnostics.ts"],
  format: ["esm"],
  outDir: "dist",
  platform: "node",
  target: "es2022",
  treeshake: true,
  tsconfig: "./tsconfig.build.json",
});
