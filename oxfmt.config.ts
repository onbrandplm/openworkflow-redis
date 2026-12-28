import { defineConfig } from "oxfmt";

export default defineConfig({
  printWidth: 80,
  sortImports: {},
  sortPackageJson: {},
  ignorePatterns: [
    "dist",
    "node_modules",
    "package-lock.json",
    ".superpowers",
    "docs/superpowers",
    "examples/out",
  ],
});
