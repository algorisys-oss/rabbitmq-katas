import { describe, it, expect } from "vitest";

describe("fundamentals", () => {
  it("should be a placeholder test", () => {
    expect(true).toBe(true);
  });

  it("should export the expected functions", async () => {
    const mod = await import("../src/fundamentals.js");
    expect(typeof mod.publish).toBe("function");
    expect(typeof mod.consume).toBe("function");
    expect(typeof mod.listQueues).toBe("function");
  });
});
