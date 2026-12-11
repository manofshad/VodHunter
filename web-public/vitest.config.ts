import { defineConfig } from "vitest/config";

const disableNodeWebStorage = "--no-experimental-webstorage";
const jsdomOwnsLocalStorage = process.allowedNodeEnvironmentFlags.has(disableNodeWebStorage)
  ? [disableNodeWebStorage]
  : [];

export default defineConfig({
  test: {
    environment: "jsdom",
    setupFiles: "./src/test/setup.ts",
    poolOptions: {
      forks: { execArgv: jsdomOwnsLocalStorage },
      threads: { execArgv: jsdomOwnsLocalStorage },
    },
  },
});
