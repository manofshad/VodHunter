import js from "@eslint/js";
import reactHooks from "eslint-plugin-react-hooks";
import tseslint from "typescript-eslint";

const ALLOWED_DIRECTIVES = ["/ <reference", "@vite-ignore", "#__PURE__"];

const noComments = {
  meta: {
    type: "suggestion",
    messages: { comment: "Comments are not allowed; put intent in names, types or tests." },
    schema: [],
  },
  create(context) {
    return {
      Program() {
        for (const comment of context.sourceCode.getAllComments()) {
          if (!ALLOWED_DIRECTIVES.some((directive) => comment.value.trim().startsWith(directive))) {
            context.report({ loc: comment.loc, messageId: "comment" });
          }
        }
      },
    };
  },
};

export default tseslint.config(
  { ignores: ["dist", "node_modules"] },
  js.configs.recommended,
  tseslint.configs.strict,
  reactHooks.configs.flat["recommended-latest"],
  {
    files: ["**/*.{ts,tsx,js}"],
    plugins: { vodhunter: { rules: { "no-comments": noComments } } },
    rules: {
      "vodhunter/no-comments": "error",
      "no-console": "error",
      "react-hooks/exhaustive-deps": "error",
      "no-empty": ["error", { allowEmptyCatch: true }],
      "no-restricted-globals": ["error", { name: "fetch", message: "Call the API only through src/api/client.ts." }],
      "no-restricted-properties": [
        "error",
        { object: "window", property: "fetch", message: "Call the API only through src/api/client.ts." },
        { object: "globalThis", property: "fetch", message: "Call the API only through src/api/client.ts." },
      ],
    },
  },
  {
    files: ["src/api/**/*.ts"],
    rules: { "no-restricted-globals": "off", "no-restricted-properties": "off" },
  },
  {
    files: ["**/*.test.{ts,tsx}", "src/test/**"],
    rules: { "@typescript-eslint/no-non-null-assertion": "off" },
  },
);
