import { describe, expect, it } from "vitest";

import { sanitizeConfigInput } from "../src/lib/config.js";

describe("config helpers", () => {
  it("sanitizes brokers and preserves optional fields", () => {
    expect(
      sanitizeConfigInput({
        brokers: [" localhost:9092 ", "", "localhost:9093"],
        clientId: "demo",
        ssl: true
      }),
    ).toEqual({
      brokers: ["localhost:9092", "localhost:9093"],
      clientId: "demo",
      ssl: true
    });
  });

  it("rejects unsupported sasl mechanisms", () => {
    expect(() =>
      sanitizeConfigInput({
        sasl: {
          mechanism: "oauth" as "plain",
          username: "demo",
          password: "secret"
        }
      }),
    ).toThrow("Unsupported SASL mechanism");
  });
});
