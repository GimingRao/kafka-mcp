import type { TopicMessage } from "./types.js";

export function includesInsensitive(input: string, search?: string): boolean {
  if (!search) {
    return true;
  }

  return input.toLowerCase().includes(search.toLowerCase());
}

export function filterTopics(topics: string[], search?: string): string[] {
  return topics.filter((topic) => includesInsensitive(topic, search));
}

export function matchMessage(message: TopicMessage, search?: string): boolean {
  if (!search) {
    return true;
  }

  const haystacks = [
    message.topic,
    message.key ?? "",
    message.value ?? "",
    JSON.stringify(message.headers)
  ];

  return haystacks.some((item) => includesInsensitive(item, search));
}
