#!/usr/bin/env node

import { Command } from "commander";

import {
  readUserConfig,
  sanitizeConfigInput,
  USER_CONFIG_PATH,
  writeUserConfig
} from "./lib/config.js";
import { formatRows } from "./lib/format.js";
import { KafkaCliService } from "./lib/kafka.js";
import { installSkill, type SkillTarget } from "./lib/skill-installer.js";

const program = new Command();
let service: KafkaCliService | undefined;

function getService(): KafkaCliService {
  service ??= new KafkaCliService();
  return service;
}

program
  .name("kafka-mcp")
  .description("Kafka CLI for topics, messages, and consumer group inspection")
  .version("0.1.4");

const configCommand = new Command("config")
  .description("Manage kafka-mcp config under ~/.config/kafka-mcp/config.json");

configCommand
  .command("path")
  .description("Print the user config file path")
  .action(() => {
    console.log(USER_CONFIG_PATH);
  });

configCommand
  .command("show")
  .description("Show the user config stored under ~/.config")
  .action(() => {
    console.log(JSON.stringify(readUserConfig(), null, 2));
  });

configCommand
  .command("set")
  .description("Write Kafka connection config to ~/.config/kafka-mcp/config.json")
  .requiredOption("-b, --brokers <brokers>", "Comma-separated broker list, for example localhost:9092,localhost:9093")
  .option("-c, --client-id <clientId>", "Kafka client id", "kafka-mcp-cli")
  .option("--ssl", "Enable SSL")
  .option("--no-ssl", "Disable SSL")
  .option("--sasl-mechanism <mechanism>", "SASL mechanism: plain | scram-sha-256 | scram-sha-512")
  .option("--sasl-username <username>", "SASL username")
  .option("--sasl-password <password>", "SASL password")
  .action(async (options) => {
    const nextConfig = sanitizeConfigInput({
      brokers: options.brokers.split(","),
      clientId: options.clientId,
      ssl: options.ssl,
      sasl: options.saslMechanism
        ? {
            mechanism: options.saslMechanism,
            username: options.saslUsername ?? "",
            password: options.saslPassword ?? ""
          }
        : undefined
    });

    if (options.saslMechanism && (!options.saslUsername || !options.saslPassword)) {
      throw new Error("SASL username and password are required when sasl-mechanism is set.");
    }

    await writeUserConfig(nextConfig);
    console.log(`Wrote config to: ${USER_CONFIG_PATH}`);
  });

program.addCommand(configCommand);

const groupCommand = new Command("group")
  .description("Run detailed consumer group inspection commands");

groupCommand
  .command("describe")
  .description("Show a detailed consumer group report across all assigned topics")
  .requiredOption("-g, --group <groupId>", "Consumer group id")
  .action(async (options) => {
    const group = await getService().getGroupDescribe(options.group);

    console.log(`group: ${group.groupId}`);
    console.log(`state: ${group.state}`);
    console.log(`protocol: ${group.protocol}`);
    console.log(`protocolType: ${group.protocolType}`);
    console.log("");
    console.log("members:");
    console.log(
      formatRows(
        group.members.map((member) => ({
          memberId: member.memberId,
          clientId: member.clientId,
          consumerHost: member.consumerId,
          assignments: member.assignments
            .map((assignment) => `${assignment.topic}[${assignment.partitions.join(",")}]`)
            .join(" ")
        })),
      ),
    );

    for (const topic of group.topics) {
      console.log("");
      console.log(`topic: ${topic.topic}`);
      console.log(
        formatRows(
          topic.partitions.map((partition) => ({
            partition: partition.partition,
            memberId: partition.memberId ?? "",
            clientId: partition.clientId ?? "",
            consumerHost: partition.consumerId ?? "",
            committed: partition.committedOffset,
            latest: partition.latestOffset,
            lag: partition.lag ?? ""
          })),
        ),
      );
    }
  });

program.addCommand(groupCommand);

program
  .command("topics")
  .description("List topics")
  .option("-s, --search <keyword>", "Filter topic names")
  .action(async (options) => {
    const topics = await getService().listTopics(options.search);
    console.log(formatRows(topics.map((topic) => ({ topic }))));
  });

program
  .command("topic")
  .description("Show metadata for a topic")
  .requiredOption("-t, --topic <topic>", "Topic name")
  .action(async (options) => {
    const topic = await getService().getTopicMetadata(options.topic);
    if (!topic) {
      throw new Error(`Topic not found: ${options.topic}`);
    }

    console.log(
      formatRows(
        topic.partitions.map((partition) => ({
          partition: partition.partitionId,
          leader: partition.leader,
          replicas: partition.replicas.join(","),
          isr: partition.isr.join(",")
        })),
      ),
    );
  });

program
  .command("messages")
  .description("Read messages from a topic")
  .requiredOption("-t, --topic <topic>", "Topic name")
  .option("-s, --search <keyword>", "Filter by topic, key, value, or headers")
  .option("-l, --limit <number>", "Max matching messages", "10")
  .option("--timeout-ms <number>", "Stop after N milliseconds", "5000")
  .option("--latest", "Read from latest offsets instead of beginning")
  .action(async (options) => {
    const messages = await getService().consumeMessages({
      topic: options.topic,
      search: options.search,
      limit: Number.parseInt(options.limit, 10),
      timeoutMs: Number.parseInt(options.timeoutMs, 10),
      fromBeginning: !options.latest
    });

    console.log(
      formatRows(
        messages.map((message) => ({
          partition: message.partition,
          offset: message.offset,
          timestamp: message.timestamp ?? "",
          key: message.key ?? "",
          value: message.value ?? ""
        })),
      ),
    );
  });

program
  .command("groups")
  .description("List consumer groups")
  .option("-s, --search <keyword>", "Filter group ids")
  .action(async (options) => {
    const groups = await getService().listConsumerGroups(options.search);
    console.log(formatRows(groups.map((groupId) => ({ groupId }))));
  });

program
  .command("group-progress")
  .description("Show a consumer group's progress on a topic")
  .requiredOption("-g, --group <groupId>", "Consumer group id")
  .requiredOption("-t, --topic <topic>", "Topic name")
  .action(async (options) => {
    const progress = await getService().getGroupTopicProgress(options.group, options.topic);

    console.log(`group: ${progress.groupId}`);
    console.log(`topic: ${progress.topic}`);
    console.log(`state: ${progress.state}`);
    console.log("");
    console.log(
      formatRows(
        progress.partitions.map((partition) => ({
          partition: partition.partition,
          memberId: partition.memberId ?? "",
          clientId: partition.clientId ?? "",
          consumerHost: partition.consumerId ?? "",
          committed: partition.committedOffset,
          latest: partition.latestOffset,
          lag: partition.lag ?? ""
        })),
      ),
    );
  });

program
  .command("skill-install")
  .description("Install a reusable skill template for Cursor, Claude, or Codex")
  .argument("<target>", "Target platform: cursor | claude | codex")
  .option("-d, --dir <path>", "Custom base directory for installation")
  .option("-f, --force", "Overwrite an existing installed file")
  .action(async (target: string, options) => {
    if (!isSkillTarget(target)) {
      throw new Error(`Unsupported target: ${target}. Expected one of: cursor, claude, codex.`);
    }

    const result = await installSkill({
      target,
      baseDir: options.dir,
      force: options.force
    });

    console.log(`Installed ${result.target} skill to: ${result.outputPath}`);
  });

function isSkillTarget(value: string): value is SkillTarget {
  return value === "cursor" || value === "claude" || value === "codex";
}

program.parseAsync(process.argv).catch((error: unknown) => {
  const message = error instanceof Error ? error.message : String(error);
  console.error(`Error: ${message}`);
  process.exitCode = 1;
});
