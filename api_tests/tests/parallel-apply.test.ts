// Needs >5 s and its own 3-node cluster to restart a member mid-burst without interrupting the phase harness.
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { Phases } from "../src/constants";
import { TypesenseProcessManager } from "../src/manager";
import { fetchSingleNode } from "../src/request";

describe(`${Phases.NO_PHASE} parallel collection apply`, () => {
  const ports = [29408, 29508, 29608];
  let manager: TypesenseProcessManager;
  let baseDir: string;
  let leader: number;
  const nodes = TypesenseProcessManager.multiNodeConfigs.map((node, i) => ({
    ...node, port: ports[i]!, peerPort: ports[i]! - 1, extraArgs: ["--thread-pool-size=4"],
  }));
  const request = (port: number, path: string, init?: RequestInit) => fetchSingleNode(path, init, port);
  const status = async (port: number): Promise<any> => (await request(port, "/status")).json();
  const create = async (name: string) => {
    const res = await request(leader, "/collections", {
      method: "POST", body: JSON.stringify({ name, fields: [{ name: "title", type: "string" }] }),
    });
    expect(res.status).toBe(201);
  };
  const startImport = (name: string, docs: object[]) => request(leader,
    `/collections/${name}/documents/import?action=upsert&return_id=true`, {
      method: "POST", body: docs.map(doc => JSON.stringify(doc)).join("\n"),
    });
  const readImport = async (res: Response) => {
    expect(res.status).toBe(200);
    const results = (await res.text()).trim().split("\n").map(line => JSON.parse(line));
    for (const result of results) expect(result.success).toBe(true);
    return results;
  };
  const imported = async (name: string, docs: object[]) => {
    const results = await readImport(await startImport(name, docs));
    expect(results.length).toBe(docs.length);
    return results;
  };
  const settled = async () => {
    const deadline = Date.now() + 60000;
    while (Date.now() < deadline) {
      try {
        const states = await Promise.all(ports.map(status));
        const health = await Promise.all(ports.map(port => request(port, "/health")));
        if (health.every(res => res.ok) &&
            states.every(s => s.queued_writes === 0 && s.known_applied_index === s.committed_index &&
                              s.committed_index === states[0].committed_index)) return;
      } catch {}
      await Bun.sleep(100);
    }
    throw new Error("Three members did not finish applying the same committed log");
  };
  const documents = async (port: number, name: string) => {
    const res = await request(port, `/collections/${name}/documents/search?q=*&sort_by=_seq_id:desc&per_page=250`);
    expect(res.status).toBe(200);
    const data: any = await res.json();
    expect(data.found).toBe(data.hits.length);
    return data.hits.map((hit: any) => hit.document);
  };
  const equalMembers = async (name: string) => {
    await settled();
    const docs = await Promise.all(ports.map(port => documents(port, name)));
    expect(docs[1]).toEqual(docs[0]);
    expect(docs[2]).toEqual(docs[0]);
    return docs[0] as { id: string; title: string }[];
  };
  const restartMember = async (index: number) => {
    const node = nodes[index]!;
    const instance = manager.processes.get(node.name)!;
    // Preserve the harness invocation and the full cluster nodes file (CI runs on Linux).
    const args = readFileSync(`/proc/${instance.process.pid}/cmdline`, "utf8").split("\0").filter(Boolean);
    await manager.stopServer(node.name);
    const process = Bun.spawn(args, { stdout: "pipe", stderr: "pipe", env: Bun.env, killSignal: "SIGINT" });
    manager.processes.set(node.name, { process, name: node.name, port: node.port });
  };

  beforeAll(async () => {
    baseDir = mkdtempSync(join(process.env.TYPESENSE_DATA_DIR!, "parallel-apply-"));
    manager = new TypesenseProcessManager(baseDir);
    manager.cleanDataDirs();
    await manager.startMultiNode(nodes);
    const states = await Promise.all(ports.map(status));
    leader = ports[states.findIndex(s => s.state === "LEADER")]!;
    expect(leader).toBeDefined();
  });
  afterAll(async () => {
    await manager?.shutdown();
    if (baseDir) rmSync(baseDir, { recursive: true, force: true });
  });

  it("keeps overlapping values, generated IDs and sequence order through a mid-burst restart", async () => {
    const name = "parallel_versions";
    await create(name);
    const existing = Array.from({ length: 64 }, (_, i) => ({ id: `existing-${i}`, title: "seed" }));
    await imported(name, [...existing, { id: "deleted", title: "seed" }]);
    await settled();
    const batches = Array.from({ length: 12 }, (_, batch) => [
      ...Array.from({ length: 512 }, (_, i) => ({ id: `existing-${i % 64}`, title: `batch-${batch} ` + "word ".repeat(80) })),
      ...Array.from({ length: 4 }, (_, i) => ({ id: `new-${batch}-${i}`, title: `new-${batch}-${i}` })),
      { id: "deleted", title: `delete-batch-${batch}` },
      ...(batch === 6 ? [{ title: "generated-document" }] : []),
    ]);
    // Headers mean all chunks of these requests were enqueued, though apply can still be in flight.
    const first = await Promise.all(batches.slice(0, 6).map(docs => startImport(name, docs)));
    const firstResults = Promise.all(first.map(readImport));
    const baseline = (await status(leader)).committed_index;
    const deletion = request(leader, `/collections/${name}/documents/deleted`, { method: "DELETE" });
    // Commit the delete between the two waves that write the same ID.
    const deadline = Date.now() + 30000;
    while ((await status(leader)).committed_index === baseline) {
      if (Date.now() > deadline) throw new Error("Delete did not enter Raft");
      await Bun.sleep(10);
    }
    const later = batches.slice(6).map(docs => imported(name, docs));
    const restart = restartMember(ports.findIndex(port => port !== leader));
    const results = [...await firstResults, ...await Promise.all(later)];
    expect((await deletion).status).toBe(200);
    await restart;
    const burstDocs = await equalMembers(name);
    const generatedId = results[6]!.at(-1)!.id;
    expect(typeof generatedId).toBe("string");
    expect(burstDocs.length).toBe(114);
    expect(burstDocs.find(doc => doc.id === generatedId)?.title).toBe("generated-document");
    expect(burstDocs.find(doc => doc.id === "deleted")).toBeDefined();
    await imported(name, existing.map(doc => ({ ...doc, title: "newest" })));
    const docs = await equalMembers(name);
    for (const doc of existing) expect(docs.find(d => d.id === doc.id)?.title).toBe("newest");
  }, 180000);

  it("keeps a later upsert when an older multi-chunk import finishes last", async () => {
    const name = "parallel_stale_order";
    await create(name);
    await imported(name, [{ id: "prefix", title: "seed" }, { id: "target", title: "seed" }]);
    await settled();
    // The first response headers require the older request's last chunk to be committed.
    // Leave its large return_doc response unread: backpressure parks the older apply while
    // a free worker finishes the later update to a disjoint, already-existing target.
    const olderDocs = [
      ...Array.from({ length: 8192 }, () => ({ id: "prefix", title: "work ".repeat(512) })),
      { id: "prefix", title: "prefix-done" },
      { id: "target", title: "version-10" },
    ];
    const older = await request(leader,
      `/collections/${name}/documents/import?action=upsert&return_doc=true`, {
        method: "POST", body: olderDocs.map(doc => JSON.stringify(doc)).join("\n"),
      });
    try {
      await imported(name, [{ id: "target", title: "version-20" }]);
      // Prove the older request has not reached its target yet; a serial execution must fail.
      const prefix = await request(leader, `/collections/${name}/documents/prefix`);
      expect(prefix.status).toBe(200);
      expect((await prefix.json() as { title: string }).title).not.toBe("prefix-done");
    } finally {
      await readImport(older); // Release backpressure and let the older target line apply last.
    }
    await settled();
    for (const port of ports) {
      const target = await request(port, `/collections/${name}/documents/target`);
      expect(target.status).toBe(200);
      expect((await target.json() as { title: string }).title).toBe("version-20");
    }
  }, 180000);

  it("drains imports before drop and recreate without old documents in the new collection", async () => {
    leader = ports[(await Promise.all(ports.map(status))).findIndex(s => s.state === "LEADER")]!;
    const name = "parallel_drop";
    await create(name);
    await imported(name, [{ id: "old", title: "old" }]);
    // Each request spans many chunks. Its response starts only after its last chunk was enqueued.
    const responses = await Promise.all(Array.from({ length: 8 }, () => startImport(name,
      Array.from({ length: 352 }, () => ({ id: "old", title: "old " + "word ".repeat(240) })))));
    const draining = Promise.all(responses.map(readImport));
    const drop = request(leader, `/collections/${name}`, { method: "DELETE" });
    await draining;
    expect((await drop).status).toBe(200);
    await create(name);
    await imported(name, [{ id: "fresh", title: "fresh" }]);
    expect(await equalMembers(name)).toEqual([{ id: "fresh", title: "fresh" }]);
  }, 120000);
});
