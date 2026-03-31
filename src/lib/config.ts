import { existsSync, readFileSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

import type { KafkaCliConfig } from "./types.js";

const DEFAULT_CLIENT_ID = "kafka-mcp-cli";
export const USER_CONFIG_PATH = join(homedir(), ".config", "kafka-mcp", "config.json");
const CONFIG_CANDIDATES = [
  resolve(process.cwd(), ".kafka-mcp.json"),
  USER_CONFIG_PATH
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

export function readUserConfig(): Partial<KafkaCliConfig> {
  if (!existsSync(USER_CONFIG_PATH)) {
    return {};
  }

  return JSON.parse(readFileSync(USER_CONFIG_PATH, "utf8")) as Partial<KafkaCliConfig>;
}

export async function writeUserConfig(config: Partial<KafkaCliConfig>): Promise<void> {
  await mkdir(dirname(USER_CONFIG_PATH), { recursive: true });
  await writeFile(USER_CONFIG_PATH, `${JSON.stringify(config, null, 2)}\n`, "utf8");
}

export function sanitizeConfigInput(config: Partial<KafkaCliConfig>): Partial<KafkaCliConfig> {
  const sanitized: Partial<KafkaCliConfig> = {};

  if (config.brokers) {
    sanitized.brokers = config.brokers.map((item) => item.trim()).filter(Boolean);
  }

  if (config.clientId) {
    sanitized.clientId = config.clientId;
  }

  if (config.ssl !== undefined) {
    sanitized.ssl = config.ssl;
  }

  if (config.sasl) {
    if (!isSupportedMechanism(config.sasl.mechanism)) {
      throw new Error(`Unsupported SASL mechanism: ${config.sasl.mechanism}`);
    }

    sanitized.sasl = {
      mechanism: config.sasl.mechanism,
      username: config.sasl.username,
      password: config.sasl.password
    };
  }

  return sanitized;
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
