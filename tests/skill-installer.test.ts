import { readFile, rm } from "node:fs/promises";

import { afterEach, describe, expect, it } from "vitest";

import { installSkill } from "../src/lib/skill-installer.js";

const createdRoots = new Set<string>();

afterEach(async () => {
  await Promise.all(Array.from(createdRoots).map((root) => rm(root, { recursive: true, force: true })));
  createdRoots.clear();
});

describe("skill installer", () => {
  it("installs a cursor rule into a custom directory", async () => {
    const root = "/tmp/kafka-mcp-skill-test-cursor";
    createdRoots.add(root);

    const result = await installSkill({
      target: "cursor",
      baseDir: root,
      force: true
    });

    expect(result.outputPath).toBe("/tmp/kafka-mcp-skill-test-cursor/.cursor/rules/kafka-mcp.mdc");
    await expect(readFile(result.outputPath, "utf8")).resolves.toContain("npx kafka-mcp topics");
  });

  it("installs a claude command into a custom directory", async () => {
    const root = "/tmp/kafka-mcp-skill-test-claude";
    createdRoots.add(root);

    const result = await installSkill({
      target: "claude",
      baseDir: root,
      force: true
    });

    expect(result.outputPath).toBe("/tmp/kafka-mcp-skill-test-claude/.claude/commands/kafka-mcp.md");
    await expect(readFile(result.outputPath, "utf8")).resolves.toContain("npx kafka-mcp groups");
  });
});
