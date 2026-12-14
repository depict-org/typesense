// About 150 s, own 3-node cluster to stop a follower then the leader; the 60-tick timer (typesense_server_utils.cpp:448-449) needs ~120 s for two checks and cannot be shortened by snapshot-interval=1.
import { describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { Phases } from "../src/constants";
import { TypesenseProcessManager } from "../src/manager";
import { fetchSingleNode } from "../src/request";

describe(`${Phases.NO_PHASE} log tail retention`, () => {
  it("keeps a stopped peer's log tail on a follower that later becomes leader", async () => {
    const baseDir = mkdtempSync(join(process.env.TYPESENSE_DATA_DIR!, "log-tail-"));
    const manager = new TypesenseProcessManager(baseDir);
    const nodes = TypesenseProcessManager.multiNodeConfigs.map((node, index) => ({
      ...node, port: 31408 + index * 100, peerPort: 31407 + index * 100,
      extraArgs: ["--snapshot-interval-seconds=1", "--thread-pool-size=4"],
    }));
    const request = (port: number, path: string, init?: RequestInit) => fetchSingleNode(path, init, port);
    const status = async (port: number): Promise<any> => (await request(port, "/status")).json();
    const log = (node: typeof nodes[number]) => readFileSync(join(baseDir, "logs", node.logDir, "typesense.log"), "utf8");
    const collection = "log_tail_retention";
    try {
      manager.cleanDataDirs();
      await manager.startMultiNode(nodes);
      // Wait out the harness vote: observe one leader and two followers across two election periods.
      const settleDeadline = Date.now() + 20000;
      let stableLeaderSince = 0;
      let stableLeaderIndex = -1;
      while (true) {
        const states = await Promise.all(nodes.map(node => status(node.port)));
        const leaderIndex = states.findIndex(state => state.state === "LEADER");
        if (leaderIndex >= 0 && states.every((state, index) => state.state === (index === leaderIndex ? "LEADER" : "FOLLOWER"))) {
          if (stableLeaderIndex !== leaderIndex) {
            stableLeaderIndex = leaderIndex;
            stableLeaderSince = Date.now();
          }
          if (Date.now() - stableLeaderSince >= 10000) break;
        } else {
          stableLeaderIndex = -1;
        }
        if (Date.now() > settleDeadline) throw new Error(`Cluster did not settle after the harness vote: ${JSON.stringify(states)}`);
        await Bun.sleep(100);
      }
      const leader = nodes[stableLeaderIndex]!;
      const followers = nodes.filter(node => node !== leader);
      const retainingFollower = followers[0]!;
      const stoppedFollower = followers[1]!;
      expect((await request(leader.port, "/collections", {
        method: "POST", body: JSON.stringify({ name: collection, fields: [{ name: "title", type: "string" }] }),
      })).status).toBe(201);
      let documentsWritten = 0;
      const writeDocument = async () => {
        const response = await request(leader.port, `/collections/${collection}/documents`, {
          method: "POST", body: JSON.stringify({ id: String(documentsWritten), title: "retained log" }),
        });
        expect(response.status).toBe(201);
        await response.text();
        documentsWritten++;
      };
      await writeDocument();
      const seedDeadline = Date.now() + 20000;
      while ((await status(stoppedFollower.port)).known_applied_index < (await status(leader.port)).committed_index) {
        if (Date.now() > seedDeadline) throw new Error("Stopped follower did not apply the seed");
        await Bun.sleep(100);
      }
      const instance = manager.processes.get(stoppedFollower.name)!;
      const restartArgs = readFileSync(`/proc/${instance.process.pid}/cmdline`, "utf8").split("\0").filter(Boolean);
      expect((await status(leader.port)).state).toBe("LEADER");
      await manager.stopServer(stoppedFollower.name);
      const followerLogStart = log(stoppedFollower).length;
      const retainingLogStart = log(retainingFollower).length;
      const timedChecks = () => (log(retainingFollower).slice(retainingLogStart).match(/Snapshot timer is active/g) ?? []).length;
      const holdDeadline = Date.now() + 135000;
      while (timedChecks() < 2) {
        if (Date.now() > holdDeadline) throw new Error(`Expected two timed checks, saw ${timedChecks()}`);
        await writeDocument();
        await Bun.sleep(100);
      }
      expect((await status(retainingFollower.port)).state).toBe("FOLLOWER");
      console.log(`Stopped peer held for two timed checks; wrote ${documentsWritten} documents`);
      await manager.stopServer(leader.name);
      const restarted = Bun.spawn(restartArgs, { stdout: "pipe", stderr: "pipe", env: Bun.env, killSignal: "SIGINT" });
      manager.processes.set(stoppedFollower.name, { process: restarted, name: stoppedFollower.name, port: stoppedFollower.port });
      const catchupDeadline = Date.now() + 60000;
      while (true) {
        try {
          const follower = await status(stoppedFollower.port);
          const promoted = await status(retainingFollower.port);
          if ((await request(stoppedFollower.port, "/health")).ok &&
              (await request(retainingFollower.port, "/health")).ok && promoted.state === "LEADER" &&
              follower.known_applied_index === promoted.committed_index && follower.queued_writes === 0) break;
        } catch {}
        if (Date.now() > catchupDeadline) throw new Error("Peer did not become healthy and catch up within 60 s");
        await Bun.sleep(100);
      }
      const returnedFollowerLog = log(stoppedFollower).slice(followerLogStart);
      expect(returnedFollowerLog).not.toContain("received InstallSnapshotRequest");
      const documents = await Promise.all([retainingFollower, stoppedFollower].map(async node => {
        const response = await request(node.port, `/collections/${collection}/documents/export`);
        expect(response.status).toBe(200);
        return (await response.text()).trim().split("\n").sort();
      }));
      expect(documents[0]!.length).toBe(documentsWritten);
      expect(documents[1]).toEqual(documents[0]);
      console.log(`Log catch-up without InstallSnapshot; both members have ${documentsWritten} identical documents`);
    } finally {
      await manager.shutdown();
      rmSync(baseDir, { recursive: true, force: true });
    }
  }, 210000);
});
