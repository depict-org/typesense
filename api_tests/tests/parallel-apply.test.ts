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
        if (states.every(s => s.queued_writes === 0 && s.committed_index === states[0].committed_index)) return;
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
  }, 60000);
  afterAll(async () => {
    await manager?.shutdown();
    if (baseDir) rmSync(baseDir, { recursive: true, force: true });
  }, 60000);

  it("keeps overlapping values, generated IDs and sequence order through a mid-burst restart and snapshot", async () => {
    const name = "parallel_versions";
    await create(name);
    const existing = Array.from({ length: 64 }, (_, i) => ({ id: `existing-${i}`, title: "seed" }));
    await imported(name, [...existing, { id: "deleted", title: "seed" }]);
    await settled();
    const baseline = (await status(leader)).committed_index;
    const burst = Array.from({ length: 12 }, (_, batch) => imported(name, [
      ...Array.from({ length: 512 }, (_, i) => ({ id: `existing-${i % 64}`, title: `batch-${batch} ` + "word ".repeat(80) })),
      ...Array.from({ length: 4 }, (_, i) => ({ id: `new-${batch}-${i}`, title: `new-${batch}-${i}` })),
      ...(batch === 6 ? [{ title: "generated-document" }] : []),
    ]));
    // Delete mid-burst; subsequent lines do not write this ID.
    const deadline = Date.now() + 30000;
    while ((await status(leader)).committed_index === baseline) {
      if (Date.now() > deadline) throw new Error("Burst did not enter Raft");
      await Bun.sleep(10);
    }
    const deletion = request(leader, `/collections/${name}/documents/deleted`, { method: "DELETE" });
    const restart = restartMember(ports.findIndex(port => port !== leader));
    const results = await Promise.all(burst);
    expect((await deletion).status).toBe(200);
    await restart;
    const generatedId = results[6]!.at(-1)!.id;
    expect(typeof generatedId).toBe("string");
    await imported(name, existing.map(doc => ({ ...doc, title: "newest" })));
    const verify = async () => {
      const docs = await equalMembers(name);
      expect(docs.length).toBe(113);
      expect(docs.find(doc => doc.id === generatedId)?.title).toBe("generated-document");
      expect(docs.some(doc => doc.id === "deleted")).toBe(false);
      for (const doc of existing) expect(docs.find(d => d.id === doc.id)?.title).toBe("newest");
      return docs;
    };
    const before = await verify();
    // Own-cluster equivalents of MULTI_SNAPSHOT and MULTI_RESTARTED.
    for (const port of ports) await manager.createSnapshot(port, join(baseDir, `snapshot-${port}`));
    await manager.shutdown();
    await manager.startMultiNode(nodes);
    expect(await verify()).toEqual(before);
  }, 180000);

  it("drains imports before drop and recreate without old documents in the new collection", async () => {
    leader = ports[(await Promise.all(ports.map(status))).findIndex(s => s.state === "LEADER")]!;
    const name = "parallel_drop";
    await create(name);
    await imported(name, [{ id: "old", title: "old" }]);
    // Each request spans many chunks. Its response starts only after its last chunk was enqueued.
    const responses = await Promise.all(Array.from({ length: 8 }, () => startImport(name,
      Array.from({ length: 1024 }, () => ({ id: "old", title: "old " + "word ".repeat(240) })))));
    const draining = Promise.all(responses.map(readImport));
    const drop = request(leader, `/collections/${name}`, { method: "DELETE" });
    await draining;
    expect((await drop).status).toBe(200);
    await create(name);
    await imported(name, [{ id: "fresh", title: "fresh" }]);
    expect(await equalMembers(name)).toEqual([{ id: "fresh", title: "fresh" }]);
  }, 120000);
});
