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
- If configuration may be missing, start with \`npx kafka-mcp config show\` or write it with \`npx kafka-mcp config set --brokers <host:port>\`.
- Use \`npx kafka-mcp topics --search <keyword>\` when the exact topic is unknown.
- Use \`npx kafka-mcp topic --topic <topic>\` to inspect topic partition metadata.
- Use \`npx kafka-mcp messages --topic <topic> --search <keyword> --limit <n>\` to preview messages.
- Use \`npx kafka-mcp groups --search <keyword>\` to find consumer groups.
- Use \`npx kafka-mcp group describe --group <groupId>\` for a broad group report across all assigned topics.
- Use \`npx kafka-mcp group-progress --group <groupId> --topic <topic>\` for focused lag analysis on one topic.
- Keep limits small unless the user explicitly asks for broader inspection.
- Summarize only the relevant topics, messages, members, or lagging partitions.
`;
  }

  if (target === "claude") {
    return `---
description: Inspect Kafka topics, messages, and consumer lag with kafka-mcp
argument-hint: [goal or topic/group details]
---

Use the published \`kafka-mcp\` CLI through \`npx kafka-mcp\` to investigate Kafka in read-only mode.

Preferred workflow:

1. If configuration may be missing, run \`npx kafka-mcp config show\`. If needed, instruct the user to configure brokers with \`npx kafka-mcp config set --brokers <host:port>\`.
2. If the exact topic is unknown, run \`npx kafka-mcp topics --search $ARGUMENTS\`.
3. If the exact consumer group is unknown, run \`npx kafka-mcp groups --search $ARGUMENTS\`.
4. For topic structure, run \`npx kafka-mcp topic --topic <topic>\`.
5. For message lookup, run \`npx kafka-mcp messages --topic <topic> --search <keyword> --limit 20\`.
6. For a broad group report, run \`npx kafka-mcp group describe --group <groupId>\`.
7. For focused lag inspection on one topic, run \`npx kafka-mcp group-progress --group <groupId> --topic <topic>\`.

When responding:

- Summarize only the relevant topics, messages, members, or lagging partitions.
- Mention topic, partition, committed offset, latest offset, and lag when reporting progress issues.
- If using \`group describe\`, call out group state, affected topics, and which member currently owns lagging partitions.
- Call out clearly when there are no matches.
`;
  }

  return `---
name: kafka-cli-inspector
description: Use this skill when you need to inspect Kafka topics, preview messages, search Kafka data, configure Kafka brokers, or analyze a consumer group's state and lag through the published kafka-mcp npm CLI.
---

# Kafka CLI Inspector

Use this skill when a user wants Kafka read-only inspection through the published \`kafka-mcp\` npm CLI.

## Command catalog

- \`npx kafka-mcp config path\` prints the user config path.
- \`npx kafka-mcp config show\` shows the user config stored under \`~/.config/kafka-mcp/config.json\`.
- \`npx kafka-mcp config set --brokers <host:port>\` writes user config.
- \`npx kafka-mcp topics --search <keyword>\` lists topics and supports fuzzy substring search.
- \`npx kafka-mcp topic --topic <topic>\` shows partition metadata for a topic.
- \`npx kafka-mcp messages --topic <topic> --search <keyword> --limit <n>\` previews messages from a topic and filters by topic, key, value, or headers.
- \`npx kafka-mcp groups --search <keyword>\` lists consumer groups and supports search.
- \`npx kafka-mcp group describe --group <groupId>\` returns a broad consumer group report across all assigned topics, including members, assignments, committed offsets, latest offsets, and lag.
- \`npx kafka-mcp group-progress --group <groupId> --topic <topic>\` shows committed offsets, latest offsets, lag, and the current member assignment per partition.

## Workflow

1. Start with configuration. If brokers may not be set, run \`npx kafka-mcp config show\`. If nothing is configured, tell the user to run \`npx kafka-mcp config set --brokers <host:port>\`.
2. Discover unknown names first. Use \`topics --search\` for topic discovery and \`groups --search\` for consumer group discovery.
3. Inspect topic structure before deep analysis when needed. Use \`topic --topic <topic>\` to confirm partitions and leaders.
4. Investigate message content with \`messages\`. Prefer small limits and a targeted search term.
5. Use \`group describe\` when the task is broad: overall group health, which topics the group touches, how partitions are assigned, or which members appear responsible for lag.
6. Use \`group-progress\` when the task is narrow: lag on one known topic, partition-by-partition ownership, or verifying whether one topic is stuck.

## Recommended patterns

- Unknown topic name: \`npx kafka-mcp topics --search order\`
- Unknown consumer group: \`npx kafka-mcp groups --search billing\`
- Verify topic layout: \`npx kafka-mcp topic --topic orders\`
- Search recent business events in messages: \`npx kafka-mcp messages --topic orders --search paid --limit 20\`
- Broad consumer diagnosis: \`npx kafka-mcp group describe --group billing-consumers\`
- Focused lag diagnosis: \`npx kafka-mcp group-progress --group billing-consumers --topic orders\`

## Output guidance

- Summarize only the relevant topics, messages, lagging partitions, and responsible members.
- Call out when a search returns no results rather than dumping empty tables.
- When reporting lag, mention the topic, partition, committed offset, latest offset, lag value, and assigned member when available.
- When using \`group describe\`, mention group state, protocol type, affected topics, and any partitions with notable lag.
- If configuration is missing, say that explicitly before suggesting deeper Kafka commands.
`;
}
