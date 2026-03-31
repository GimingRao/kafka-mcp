export interface KafkaCliConfig {
  brokers: string[];
  clientId: string;
  ssl?: boolean;
  sasl?: {
    mechanism: "plain" | "scram-sha-256" | "scram-sha-512";
    username: string;
    password: string;
  };
}

export interface TopicMessage {
  topic: string;
  partition: number;
  offset: string;
  timestamp?: string;
  key: string | null;
  value: string | null;
  headers: Record<string, string>;
}

export interface GroupPartitionProgress {
  partition: number;
  memberId: string | null;
  clientId: string | null;
  consumerId: string | null;
  committedOffset: string;
  latestOffset: string;
  lag: string | null;
}

export interface GroupTopicProgress {
  groupId: string;
  topic: string;
  state: string;
  members: Array<{
    memberId: string;
    clientId: string;
    consumerId: string;
    partitions: number[];
  }>;
  partitions: GroupPartitionProgress[];
}

export interface GroupDescribeTopic {
  topic: string;
  partitions: GroupPartitionProgress[];
}

export interface GroupDescribe {
  groupId: string;
  state: string;
  protocol: string;
  protocolType: string;
  members: Array<{
    memberId: string;
    clientId: string;
    consumerId: string;
    assignments: Array<{
      topic: string;
      partitions: number[];
    }>;
  }>;
  topics: GroupDescribeTopic[];
}
