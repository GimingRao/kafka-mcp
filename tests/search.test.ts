import { describe, expect, it } from "vitest";

import { filterTopics, includesInsensitive, matchMessage } from "../src/lib/search.js";

describe("search helpers", () => {
  it("matches topics case-insensitively", () => {
    expect(filterTopics(["orders", "payments"], "PAY")).toEqual(["payments"]);
    expect(includesInsensitive("orders.v1", "ERS")).toBe(true);
  });

  it("matches messages against key, value, and headers", () => {
    expect(
      matchMessage(
        {
          topic: "orders",
          partition: 0,
          offset: "1",
          key: "order-1",
          value: "{\"status\":\"PAID\"}",
          headers: { traceId: "abc" }
        },
        "paid",
      ),
    ).toBe(true);
    expect(
      matchMessage(
        {
          topic: "orders",
          partition: 0,
          offset: "1",
          key: "order-1",
          value: "{\"status\":\"PAID\"}",
          headers: { traceId: "abc" }
        },
        "missing",
      ),
    ).toBe(false);
  });
});
