import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { hostname } from "node:os";
import { join } from "node:path";
import { Phases } from "../src/constants";
import { z } from "zod/v4";
import { TypesenseProcessManager } from "../src/manager";
import { fetchMultiNode, fetchSingleNode } from "../src/request";

const HealthResponse = z.object({
  ok: z.boolean(),
});

describe(`${Phases.NO_PHASE} health pool`, () => {
  it("answers health and status while the search pool is occupied", async () => {
    const port = 29708;
    const baseDir = mkdtempSync(join(Bun.env.TYPESENSE_DATA_DIR!, "health-pool-"));
    const manager = new TypesenseProcessManager(baseDir);
    const workerOccupied = Promise.withResolvers<void>();
    const releaseWorker = Promise.withResolvers<void>();
    const upstream = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch() {
        workerOccupied.resolve();
        await releaseWorker.promise;
        return Response.json({});
      },
    });
    const request = (path: string, init?: RequestInit) => fetch(`http://127.0.0.1:${port}${path}`, {
      ...init,
      headers: { "X-TYPESENSE-API-KEY": "xyz", "Content-Type": "application/json" },
    });
    let proxy: Promise<number> | undefined;

    try {
      manager.cleanDataDirs();
      await manager.startMultiNode([{
        ...TypesenseProcessManager.multiNodeConfigs[0]!,
        port,
        peerPort: port - 1,
        extraArgs: ["--thread-pool-size=1"],
      }]);

      // The local upstream releases the only main-pool worker in finally.
      proxy = request("/proxy", {
        method: "POST",
        body: JSON.stringify({
          url: upstream.url.href,
          method: "GET",
          headers: { timeout_ms: "10000", num_try: "1" },
        }),
        signal: AbortSignal.timeout(12000),
      }).then(response => response.status, () => 0);
      await Promise.race([workerOccupied.promise, proxy.then(status => {
        throw new Error(`The main-pool worker did not reach the test upstream (proxy status ${status})`);
      })]);

      const signal = AbortSignal.timeout(2000);
      const search = request("/multi_search", {
        method: "POST",
        body: JSON.stringify({ searches: [] }),
        signal,
      });
      const [status, health, searchResult] = await Promise.allSettled([
        request("/status", { signal }),
        request("/health", { signal }).then(async response => ({
          status: response.status,
          body: HealthResponse.parse(await response.json()),
        })),
        search,
      ]);
      expect(searchResult).toMatchObject({ status: "rejected", reason: { name: "TimeoutError" } });
      if (status.status === "rejected") throw new Error("GET /status failed while the main worker was occupied", { cause: status.reason });
      expect(status.value.status).toBe(200);
      if (health.status === "rejected") throw new Error("GET /health failed while the main worker was occupied", { cause: health.reason });
      expect(health.value.status).toBe(200);
      expect(health.value.body.ok).toBe(true);
    } finally {
      releaseWorker.resolve();
      await proxy;
      upstream.stop(true);
      await manager.shutdown();
      rmSync(baseDir, { recursive: true, force: true });
    }
  });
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