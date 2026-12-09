import { describe, expect, it } from "bun:test";
import { hostname } from "node:os";
import { Phases } from "../src/constants";
import { z } from "zod/v4";
import { fetchMultiNode, fetchSingleNode } from "../src/request";

const HealthResponse = z.object({
  ok: z.boolean(),
});

describe(Phases.SINGLE_FRESH, () => {
  it("should identify the member and receive time on successful and missing responses", async () => {
    for (const [path, status] of [["/health", 200], ["/collections/no-such", 404]] as const) {
      const requestStartedAt = Date.now();
      const response = await fetchSingleNode(path);
      expect(response.status).toBe(status);
      const originHeader = response.headers.get("x-depict-origin") ?? "";
      expect(originHeader).toMatch(/^([^;]+);recv=(\d{13})$/);
      const [, originHostname, receiveTime] = originHeader.match(/^([^;]+);recv=(\d{13})$/)!;
      expect(originHostname).toBe(hostname());
      expect(Math.abs(Number(receiveTime) - requestStartedAt)).toBeLessThanOrEqual(1000);
    }
  });

  it("should be healthy", async () => {
    const res = await fetchSingleNode("/health");
    expect(res.ok).toBe(true);
    const data = HealthResponse.parse(await res.json());
    expect(res.status).toBe(200);
    expect(data.ok).toBe(true);
  });
});

describe(Phases.SINGLE_RESTARTED, () => {
  it("should be healthy", async () => {
    const res = await fetchSingleNode("/health");
    expect(res.ok).toBe(true);
    const data = HealthResponse.parse(await res.json());
    expect(res.status).toBe(200);
    expect(data.ok).toBe(true);
  })
});

describe(Phases.SINGLE_SNAPSHOT, () => {
  it("should be healthy", async () => {
    const res = await fetchSingleNode("/health");
    expect(res.ok).toBe(true);
    const data = HealthResponse.parse(await res.json());
    expect(res.status).toBe(200);
    expect(data.ok).toBe(true);
  })
});

describe(Phases.MULTI_FRESH, () => {
  it("should be health", async () => {
    const res = await fetchMultiNode(1, "/health");
    expect(res.ok).toBe(true);
    const data = HealthResponse.parse(await res.json());
    expect(res.status).toBe(200);
    expect(data.ok).toBe(true);
  })
});

describe(Phases.MULTI_RESTARTED, () => {
  it("should be healthy", async () => {
    const res = await fetchMultiNode(2, "/health");
    expect(res.ok).toBe(true);
    const data = HealthResponse.parse(await res.json());
    expect(res.status).toBe(200);
    expect(data.ok).toBe(true);
  })
});

describe(Phases.MULTI_SNAPSHOT, () => {
  it("should be healthy", async () => {
    const res = await fetchMultiNode(3, "/health");
    expect(res.ok).toBe(true);
    const data = HealthResponse.parse(await res.json());
    expect(res.status).toBe(200);
    expect(data.ok).toBe(true);
  })
});