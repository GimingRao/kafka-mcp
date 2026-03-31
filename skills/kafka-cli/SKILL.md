---
name: kafka-cli-inspector
description: Use this skill when you need to inspect Kafka topics, preview messages, search Kafka data, or analyze a consumer group's progress for a topic through the local kafka-mcp CLI.
---

# Kafka CLI Inspector

Use this skill when a user wants Kafka read-only inspection through the published `kafka-mcp` npm CLI.

## Commands

- `npx kafka-mcp topics --search <keyword>` lists topics and supports fuzzy substring search.
- `npx kafka-mcp topic --topic <topic>` shows partition metadata for a topic.
- `npx kafka-mcp messages --topic <topic> --search <keyword> --limit <n>` previews messages from a topic and filters by topic, key, value, or headers.
- `npx kafka-mcp groups --search <keyword>` lists consumer groups and supports search.
- `npx kafka-mcp group-progress --group <groupId> --topic <topic>` shows committed offsets, latest offsets, lag, and the current member assignment per partition.

## Workflow

1. Check that Kafka brokers are configured through `.kafka-mcp.json`, `~/.config/kafka-mcp/config.json`, or `KAFKA_BROKERS`.
2. Use `topics` or `groups` first if the exact topic or consumer group is unknown.
3. Use `messages` for lightweight investigation. Prefer small limits and a search term.
4. Use `group-progress` when the task is about backlog, lag, stuck partitions, or which consumer currently owns a partition.

## Output guidance

- Summarize only the relevant topics, messages, or lagging partitions.
- Call out when a search returns no results rather than dumping empty tables.
- When reporting lag, mention the topic, partition, committed offset, latest offset, and lag value.
