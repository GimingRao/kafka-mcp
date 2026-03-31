import { existsSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, resolve } from "node:path";

export type SkillTarget = "cursor" | "claude" | "codex";

export interface InstallSkillOptions {
  target: SkillTarget;
  baseDir?: string;
  force?: boolean;
}

export interface InstallSkillResult {
  target: SkillTarget;
  outputPath: string;
}

export async function installSkill(options: InstallSkillOptions): Promise<InstallSkillResult> {
  const outputPath = resolveInstallPath(options.target, options.baseDir);
  const content = renderSkillContent(options.target);

  await mkdir(dirname(outputPath), { recursive: true });

  if (!options.force && existsSync(outputPath)) {
    throw new Error(`Target file already exists: ${outputPath}. Re-run with --force to overwrite.`);
  }

  await writeFile(outputPath, content, "utf8");

  return {
    target: options.target,
    outputPath
  };
}

function resolveInstallPath(target: SkillTarget, baseDir?: string): string {
  if (target === "cursor") {
    return resolve(baseDir ?? process.cwd(), ".cursor", "rules", "kafka-mcp.mdc");
  }

  if (target === "claude") {
    return resolve(baseDir ?? process.cwd(), ".claude", "commands", "kafka-mcp.md");
  }

  const codexHome = process.env.CODEX_HOME ?? resolve(homedir(), ".codex");
  return resolve(baseDir ?? codexHome, "skills", "kafka-cli-inspector", "SKILL.md");
}

function renderSkillContent(target: SkillTarget): string {
  if (target === "cursor") {
    return `---
description: Kafka inspection workflow through the published kafka-mcp CLI
globs:
alwaysApply: false
---

- Use \`npx kafka-mcp\` for read-only Kafka inspection tasks.
- Start with \`npx kafka-mcp topics --search <keyword>\` when the exact topic is unknown.
- Use \`npx kafka-mcp messages --topic <topic> --search <keyword> --limit <n>\` to preview messages.
- Use \`npx kafka-mcp groups --search <keyword>\` to find consumer groups.
- Use \`npx kafka-mcp group-progress --group <groupId> --topic <topic>\` to inspect committed offsets, latest offsets, and lag.
- Keep limits small unless the user explicitly asks for broader inspection.
- Summarize only the relevant topics, messages, or lagging partitions.
`;
  }

  if (target === "claude") {
    return `---
description: Inspect Kafka topics, messages, and consumer lag with kafka-mcp
argument-hint: [goal or topic/group details]
---

Use the published \`kafka-mcp\` CLI through \`npx kafka-mcp\` to investigate Kafka in read-only mode.

Preferred workflow:

1. If the exact topic is unknown, run \`npx kafka-mcp topics --search $ARGUMENTS\`.
2. If the exact consumer group is unknown, run \`npx kafka-mcp groups --search $ARGUMENTS\`.
3. For message lookup, run \`npx kafka-mcp messages --topic <topic> --search <keyword> --limit 20\`.
4. For consumer lag, run \`npx kafka-mcp group-progress --group <groupId> --topic <topic>\`.

When responding:

- Summarize only the relevant topics, messages, or lagging partitions.
- Mention topic, partition, committed offset, latest offset, and lag when reporting progress issues.
- Call out clearly when there are no matches.
`;
  }

  return `---
name: kafka-cli-inspector
description: Use this skill when you need to inspect Kafka topics, preview messages, search Kafka data, or analyze a consumer group's progress for a topic through the published kafka-mcp npm CLI.
---

# Kafka CLI Inspector

Use this skill when a user wants Kafka read-only inspection through the published \`kafka-mcp\` npm CLI.

## Commands

- \`npx kafka-mcp topics --search <keyword>\` lists topics and supports fuzzy substring search.
- \`npx kafka-mcp topic --topic <topic>\` shows partition metadata for a topic.
- \`npx kafka-mcp messages --topic <topic> --search <keyword> --limit <n>\` previews messages from a topic and filters by topic, key, value, or headers.
- \`npx kafka-mcp groups --search <keyword>\` lists consumer groups and supports search.
- \`npx kafka-mcp group-progress --group <groupId> --topic <topic>\` shows committed offsets, latest offsets, lag, and the current member assignment per partition.

## Workflow

1. Check that Kafka brokers are configured through \`.kafka-mcp.json\`, \`~/.config/kafka-mcp/config.json\`, or \`KAFKA_BROKERS\`.
2. Use \`topics\` or \`groups\` first if the exact topic or consumer group is unknown.
3. Use \`messages\` for lightweight investigation. Prefer small limits and a search term.
4. Use \`group-progress\` when the task is about backlog, lag, stuck partitions, or which consumer currently owns a partition.

## Output guidance

- Summarize only the relevant topics, messages, or lagging partitions.
- Call out when a search returns no results rather than dumping empty tables.
- When reporting lag, mention the topic, partition, committed offset, latest offset, and lag value.
`;
}
