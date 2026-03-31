---
name: kafka-cli-inspector
description: Use this skill when you need to inspect Kafka topics, preview messages, search Kafka data, configure Kafka brokers, or analyze a consumer group's state and lag through the published kafka-mcp npm CLI.
---

# Kafka CLI Inspector

Use this skill when a user wants Kafka read-only inspection through the published `kafka-mcp` npm CLI.

## Command catalog

- `npx kafka-mcp config path` prints the user config path.
- `npx kafka-mcp config show` shows the user config stored under `~/.config/kafka-mcp/config.json`.
- `npx kafka-mcp config set --brokers <host:port>` writes user config.
- `npx kafka-mcp topics --search <keyword>` lists topics and supports fuzzy substring search.
- `npx kafka-mcp topic --topic <topic>` shows partition metadata for a topic.
- `npx kafka-mcp messages --topic <topic> --search <keyword> --limit <n>` previews messages from a topic and filters by topic, key, value, or headers.
- `npx kafka-mcp groups --search <keyword>` lists consumer groups and supports search.
- `npx kafka-mcp group describe --group <groupId>` returns a broad consumer group report across all assigned topics, including members, assignments, committed offsets, latest offsets, and lag.
- `npx kafka-mcp group-progress --group <groupId> --topic <topic>` shows committed offsets, latest offsets, lag, and the current member assignment per partition.

## Workflow

1. Start with configuration. If brokers may not be set, run `npx kafka-mcp config show`. If nothing is configured, tell the user to run `npx kafka-mcp config set --brokers <host:port>`.
2. Discover unknown names first. Use `topics --search` for topic discovery and `groups --search` for consumer group discovery.
3. Inspect topic structure before deep analysis when needed. Use `topic --topic <topic>` to confirm partitions and leaders.
4. Investigate message content with `messages`. Prefer small limits and a targeted search term.
5. Use `group describe` when the task is broad: overall group health, which topics the group touches, how partitions are assigned, or which members appear responsible for lag.
6. Use `group-progress` when the task is narrow: lag on one known topic, partition-by-partition ownership, or verifying whether one topic is stuck.

## Recommended patterns

- Unknown topic name: `npx kafka-mcp topics --search order`
- Unknown consumer group: `npx kafka-mcp groups --search billing`
- Verify topic layout: `npx kafka-mcp topic --topic orders`
- Search recent business events in messages: `npx kafka-mcp messages --topic orders --search paid --limit 20`
- Broad consumer diagnosis: `npx kafka-mcp group describe --group billing-consumers`
- Focused lag diagnosis: `npx kafka-mcp group-progress --group billing-consumers --topic orders`

## Output guidance

- Summarize only the relevant topics, messages, lagging partitions, and responsible members.
- Call out when a search returns no results rather than dumping empty tables.
- When reporting lag, mention the topic, partition, committed offset, latest offset, lag value, and assigned member when available.
- When using `group describe`, mention group state, protocol type, affected topics, and any partitions with notable lag.
- If configuration is missing, say that explicitly before suggesting deeper Kafka commands.
