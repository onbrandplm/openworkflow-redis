import type { UserConfig } from "@commitlint/types";

// Conventional Commits: `type(scope): summary`. release-please reads these
// on main to pick the next version: fix = patch, feat = minor, and a `!`
// after the type or a BREAKING CHANGE footer = major.
const config: UserConfig = {
  extends: ["@commitlint/config-conventional"],
  rules: {
    // long URLs and co-author trailers are fine
    "body-max-line-length": [0],
    "footer-max-line-length": [0],
    // summaries often start with a proper noun (Redis, Upstash)
    "subject-case": [0],
  },
};

export default config;
