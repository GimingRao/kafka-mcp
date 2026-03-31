import {
  AssignerProtocol,
  Kafka,
  type SASLOptions,
  type GroupDescription,
  type IHeaders,
  type ITopicMetadata,
  type KafkaMessage
} from "kafkajs";

import { loadConfig } from "./config.js";
import { filterTopics, matchMessage } from "./search.js";
import type { GroupDescribe, GroupPartitionProgress, GroupTopicProgress, TopicMessage } from "./types.js";

function decodeValue(value: Buffer | string | null | undefined): string | null {
  if (typeof value === "string") {
    return value;
  }

  return value ? value.toString("utf8") : null;
}

function decodeHeaderValue(value: IHeaders[string]): string {
  if (value === undefined) {
    return "";
  }

  if (Array.isArray(value)) {
    return value.map((item) => decodeValue(item) ?? "").join(",");
  }

  return decodeValue(value) ?? "";
}

function toBigIntOrNull(value: string): bigint | null {
  if (!value || value === "-1") {
    return null;
  }

  return BigInt(value);
}

export class KafkaCliService {
  private readonly kafka: Kafka;

  constructor() {
    const config = loadConfig();
    this.kafka = new Kafka({
      clientId: config.clientId,
      brokers: config.brokers,
      ssl: config.ssl,
      sasl: toKafkaSasl(config.sasl)
    });
  }

  async listTopics(search?: string): Promise<string[]> {
    const admin = this.kafka.admin();
    await admin.connect();
    try {
      const metadata = await admin.fetchTopicMetadata();
      return filterTopics(
        metadata.topics.map((topic) => topic.name).sort((left, right) => left.localeCompare(right)),
        search,
      );
    } finally {
      await admin.disconnect();
    }
  }

  async getTopicMetadata(topic: string): Promise<ITopicMetadata | undefined> {
    const admin = this.kafka.admin();
    await admin.connect();
    try {
      const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
      return metadata.topics.find((item) => item.name === topic);
    } finally {
      await admin.disconnect();
    }
  }

  async consumeMessages(options: {
    topic: string;
    search?: string;
    limit: number;
    timeoutMs: number;
    fromBeginning: boolean;
  }): Promise<TopicMessage[]> {
    const consumer = this.kafka.consumer({
      groupId: `kafka-mcp-cli-preview-${Date.now()}`
    });
    const matches: TopicMessage[] = [];

    await consumer.connect();
    await consumer.subscribe({ topic: options.topic, fromBeginning: options.fromBeginning });

    const timer = setTimeout(async () => {
      await consumer.stop();
    }, options.timeoutMs);

    try {
      await consumer.run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {
          const normalized: TopicMessage = {
            topic,
            partition,
            offset: message.offset,
            timestamp: message.timestamp,
            key: decodeMessageValue(message, "key"),
            value: decodeMessageValue(message, "value"),
            headers: Object.fromEntries(
              Object.entries(message.headers ?? {}).map(([header, value]) => [
                header,
                decodeHeaderValue(value)
              ]),
            )
          };

          if (matchMessage(normalized, options.search)) {
            matches.push(normalized);
          }

          if (matches.length >= options.limit) {
            await consumer.stop();
          }
        }
      });
    } finally {
      clearTimeout(timer);
      await consumer.disconnect();
    }

    return matches;
  }

  async listConsumerGroups(search?: string): Promise<string[]> {
    const admin = this.kafka.admin();
    await admin.connect();
    try {
      const groups = await admin.listGroups();
      return groups.groups
        .map((group) => group.groupId)
        .filter((groupId) => !search || groupId.toLowerCase().includes(search.toLowerCase()))
        .sort((left, right) => left.localeCompare(right));
    } finally {
      await admin.disconnect();
    }
  }

  async getGroupTopicProgress(groupId: string, topic: string): Promise<GroupTopicProgress> {
    const admin = this.kafka.admin();
    await admin.connect();
    try {
      const groupDescriptions = await admin.describeGroups([groupId]);
      const description = groupDescriptions.groups[0];
      if (!description) {
        throw new Error(`Consumer group not found: ${groupId}`);
      }

      const topicOffsets = await admin.fetchTopicOffsets(topic);
      const groupOffsets = await admin.fetchOffsets({ groupId, topics: [topic] });
      const groupTopicOffsets = groupOffsets[0];
      const topicAssignments = decodeAssignmentsForTopic(description, topic);
      const assignmentMap = buildAssignmentMap(description, topicAssignments);

      const partitions = topicOffsets.map((partitionOffset) => {
        const committed = groupTopicOffsets?.partitions.find(
          (partition) => partition.partition === partitionOffset.partition,
        );
        const latest = toBigIntOrNull(partitionOffset.high);
        const committedOffset = toBigIntOrNull(committed?.offset ?? "-1");
        const lag =
          latest !== null && committedOffset !== null && latest >= committedOffset
            ? (latest - committedOffset).toString()
            : null;
        const member = assignmentMap.get(partitionOffset.partition);

        return {
          partition: partitionOffset.partition,
          memberId: member?.memberId ?? null,
          clientId: member?.clientId ?? null,
          consumerId: member?.consumerId ?? null,
          committedOffset: committed?.offset ?? "-1",
          latestOffset: partitionOffset.high,
          lag
        };
      });

      return {
        groupId,
        topic,
        state: description.state,
        members: description.members.map((member) => ({
          memberId: member.memberId,
          clientId: member.clientId,
          consumerId: member.clientHost,
          partitions: topicAssignments.get(member.memberId) ?? []
        })),
        partitions
      };
    } finally {
      await admin.disconnect();
    }
  }

  async getGroupDescribe(groupId: string): Promise<GroupDescribe> {
    const admin = this.kafka.admin();
    await admin.connect();
    try {
      const groupDescriptions = await admin.describeGroups([groupId]);
      const description = groupDescriptions.groups[0];
      if (!description) {
        throw new Error(`Consumer group not found: ${groupId}`);
      }

      const groupOffsets = await admin.fetchOffsets({ groupId });
      const topics = await Promise.all(
        groupOffsets.map(async (groupTopicOffsets) => {
          const topicAssignments = decodeAssignmentsForTopic(description, groupTopicOffsets.topic);
          const assignmentMap = buildAssignmentMap(description, topicAssignments);
          const topicOffsets = await admin.fetchTopicOffsets(groupTopicOffsets.topic);

          const partitions: GroupPartitionProgress[] = topicOffsets.map((partitionOffset) => {
            const committed = groupTopicOffsets.partitions.find(
              (partition) => partition.partition === partitionOffset.partition,
            );
            const latest = toBigIntOrNull(partitionOffset.high);
            const committedOffset = toBigIntOrNull(committed?.offset ?? "-1");
            const lag =
              latest !== null && committedOffset !== null && latest >= committedOffset
                ? (latest - committedOffset).toString()
                : null;
            const member = assignmentMap.get(partitionOffset.partition);

            return {
              partition: partitionOffset.partition,
              memberId: member?.memberId ?? null,
              clientId: member?.clientId ?? null,
              consumerId: member?.consumerId ?? null,
              committedOffset: committed?.offset ?? "-1",
              latestOffset: partitionOffset.high,
              lag
            };
          });

          return {
            topic: groupTopicOffsets.topic,
            partitions
          };
        }),
      );

      const memberAssignments = decodeAssignmentsForAllTopics(description);

      return {
        groupId,
        state: description.state,
        protocol: description.protocol,
        protocolType: description.protocolType,
        members: description.members.map((member) => ({
          memberId: member.memberId,
          clientId: member.clientId,
          consumerId: member.clientHost,
          assignments: Array.from(memberAssignments.get(member.memberId)?.entries() ?? []).map(
            ([topic, partitions]) => ({
              topic,
              partitions
            }),
          ),
        })),
        topics: topics.sort((left, right) => left.topic.localeCompare(right.topic))
      };
    } finally {
      await admin.disconnect();
    }
  }
}

function buildAssignmentMap(
  description: GroupDescription,
  decodedAssignments: Map<string, number[]>,
) {
  const assignment = new Map<
    number,
    {
      memberId: string;
      clientId: string;
      consumerId: string;
    }
  >();

  for (const member of description.members) {
    for (const partition of decodedAssignments.get(member.memberId) ?? []) {
      assignment.set(partition, {
        memberId: member.memberId,
        clientId: member.clientId,
        consumerId: member.clientHost
      });
    }
  }

  return assignment;
}

function decodeAssignmentsForTopic(description: GroupDescription, topic: string): Map<string, number[]> {
  const assignments = new Map<string, number[]>();

  for (const member of description.members) {
    const decoded = AssignerProtocol.MemberAssignment.decode(member.memberAssignment);
    assignments.set(member.memberId, decoded?.assignment[topic] ?? []);
  }

  return assignments;
}

function decodeAssignmentsForAllTopics(description: GroupDescription): Map<string, Map<string, number[]>> {
  const assignments = new Map<string, Map<string, number[]>>();

  for (const member of description.members) {
    const decoded = AssignerProtocol.MemberAssignment.decode(member.memberAssignment);
    const memberAssignments = new Map<string, number[]>();

    for (const [topic, partitions] of Object.entries(decoded?.assignment ?? {})) {
      memberAssignments.set(topic, partitions);
    }

    assignments.set(member.memberId, memberAssignments);
  }

  return assignments;
}

function decodeMessageValue(message: KafkaMessage, field: "key" | "value"): string | null {
  return decodeValue(message[field]);
}

function toKafkaSasl(
  sasl: {
    mechanism: "plain" | "scram-sha-256" | "scram-sha-512";
    username: string;
    password: string;
  } | undefined,
): SASLOptions | undefined {
  if (!sasl) {
    return undefined;
  }

  if (sasl.mechanism === "plain") {
    return {
      mechanism: "plain",
      username: sasl.username,
      password: sasl.password
    };
  }

  if (sasl.mechanism === "scram-sha-256") {
    return {
      mechanism: "scram-sha-256",
      username: sasl.username,
      password: sasl.password
    };
  }

  return {
    mechanism: "scram-sha-512",
    username: sasl.username,
    password: sasl.password
  };
}
