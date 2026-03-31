import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";

import type { KafkaCliConfig } from "./types.js";

const DEFAULT_CLIENT_ID = "kafka-mcp-cli";
const CONFIG_CANDIDATES = [
  resolve(process.cwd(), ".kafka-mcp.json"),
  join(homedir(), ".config", "kafka-mcp", "config.json")
];

function isSupportedMechanism(value: string): value is NonNullable<KafkaCliConfig["sasl"]>["mechanism"] {
  return value === "plain" || value === "scram-sha-256" || value === "scram-sha-512";
}

function readConfigFile(): Partial<KafkaCliConfig> {
  for (const filePath of CONFIG_CANDIDATES) {
    if (!existsSync(filePath)) {
      continue;
    }

    const parsed = JSON.parse(readFileSync(filePath, "utf8")) as Partial<KafkaCliConfig>;
    return parsed;
  }

  return {};
}

export function loadConfig(): KafkaCliConfig {
  const fileConfig = readConfigFile();
  const brokersFromEnv = process.env.KAFKA_BROKERS
    ?.split(",")
    .map((item) => item.trim())
    .filter(Boolean);

  const brokers = brokersFromEnv ?? fileConfig.brokers ?? [];
  if (brokers.length === 0) {
    throw new Error(
      "Kafka brokers are missing. Set KAFKA_BROKERS or create .kafka-mcp.json / ~/.config/kafka-mcp/config.json.",
    );
  }

  const config: KafkaCliConfig = {
    brokers,
    clientId: process.env.KAFKA_CLIENT_ID || fileConfig.clientId || DEFAULT_CLIENT_ID
  };

  const ssl = process.env.KAFKA_SSL;
  if (ssl !== undefined) {
    config.ssl = ssl === "true";
  } else if (fileConfig.ssl !== undefined) {
    config.ssl = fileConfig.ssl;
  }

  const mechanism =
    process.env.KAFKA_SASL_MECHANISM ??
    fileConfig.sasl?.mechanism;
  const username =
    process.env.KAFKA_SASL_USERNAME ??
    fileConfig.sasl?.username;
  const password =
    process.env.KAFKA_SASL_PASSWORD ??
    fileConfig.sasl?.password;

  if (mechanism && username && password) {
    if (!isSupportedMechanism(mechanism)) {
      throw new Error(`Unsupported SASL mechanism: ${mechanism}`);
    }

    config.sasl = {
      mechanism,
      username,
      password
    };
  }

  return config;
}
