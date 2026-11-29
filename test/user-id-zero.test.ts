import assert from "node:assert/strict";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import { buildNodeServiceHandlers } from "../app/grpcServer.ts";
import { UserService } from "../app/UserService.ts";

// Regression tests for #275: user id 0 is valid. Falsy checks used to throw
// RangeError out of the async lookup/remove handlers.

const NOT_FOUND = grpc.status.NOT_FOUND;
const INVALID_ARGUMENT = grpc.status.INVALID_ARGUMENT;

function localNode(id = 0): UserService {
  const node = new UserService({ id, host: "localhost", port: 9999 });
  node.logger.level = "silent";
  // Route every key to this node so the test never opens a socket.
  node.findSuccessor = async () => node.encapsulateSelf();
  return node;
}

function statusCode(err: unknown): number | undefined {
  return (err as { code?: number } | null)?.code;
}

test("lookupReplicated(0) and removeReplicated(0) return a status and do not throw", async () => {
  const node = localNode();

  const lookup = await node.lookupReplicated(0);
  assert.equal(statusCode(lookup.err), NOT_FOUND);
  assert.equal(lookup.user, null);

  const removed = await node.removeReplicated(0);
  assert.equal(statusCode(removed), NOT_FOUND);
});

test("a stored user 0 can be looked up and removed", async () => {
  const node = localNode();
  const inserted = await node.insertReplicated({
    user: { id: 0, displayName: "zero" },
    edit: false,
  });
  assert.equal(inserted, null);

  const found = await node.lookupReplicated(0);
  assert.equal(found.err, null);
  assert.equal((found.user as { id: number; displayName: string }).id, 0);
  assert.equal((found.user as { displayName: string }).displayName, "zero");

  const removed = await node.removeReplicated(0);
  assert.equal(removed, null);

  const after = await node.lookupReplicated(0);
  assert.equal(statusCode(after.err), NOT_FOUND);
});

test("a missing user id is INVALID_ARGUMENT and does not throw", async () => {
  const node = localNode();

  const lookup = await node.lookupReplicated(undefined);
  assert.equal(statusCode(lookup.err), INVALID_ARGUMENT);
  assert.equal(lookup.user, null);

  const removed = await node.removeReplicated(null);
  assert.equal(statusCode(removed), INVALID_ARGUMENT);
});

test("async insert, lookup, and remove handlers callback errors instead of rejecting", async () => {
  const node = localNode();
  const boom = new Error("boom");
  node.insertReplicated = async () => {
    throw boom;
  };
  node.lookupReplicated = async () => {
    throw boom;
  };
  node.removeReplicated = async () => {
    throw boom;
  };

  const handlers = buildNodeServiceHandlers(node) as any;

  async function invoke(method: string, request: unknown): Promise<unknown> {
    return new Promise((resolve, reject) => {
      Promise.resolve(
        handlers[method]({ request }, (err: unknown) => resolve(err)),
      ).catch(reject);
    });
  }

  assert.equal(await invoke("insert", { user: { id: 0 } }), boom);
  assert.equal(await invoke("lookup", { id: 0 }), boom);
  assert.equal(await invoke("remove", { id: 0 }), boom);
});

test("joinCluster keeps an explicit node id of 0", async () => {
  const node = new UserService({ id: 0, host: "localhost", port: 9999 });
  node.logger.level = "silent";
  try {
    await node.joinCluster({ id: null, host: "localhost", port: 9999 });
    assert.equal(node.id, 0);
  } finally {
    node.stopMaintenance();
  }
});
