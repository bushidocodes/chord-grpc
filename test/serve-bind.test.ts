import assert from "node:assert/strict";
import net from "node:net";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import path from "path";

// Regression test for #277: serve() must not return until bindAsync has
// finished, and the entrypoint awaits that promise before joinCluster.
// Otherwise a joining node can be asked to accept RPCs before it is listening.
process.env.GRPC_CERTS_DIR = path.resolve(
  import.meta.dirname,
  "./no-such-certs-dir",
);

const PORT = 38477;

test("serve() resolves from the bindAsync callback, once the port is listening", async () => {
  const { UserService } = await import("../app/UserService.ts");
  const node = new UserService({ host: "127.0.0.1", port: PORT });
  node.logger.level = "silent";

  const original = grpc.Server.prototype.bindAsync;
  let resolved = false;
  let sawCallback = false;
  let resolvedBeforeCallback = false;
  grpc.Server.prototype.bindAsync = function (
    this: grpc.Server,
    port: string,
    creds: grpc.ServerCredentials,
    callback: (error: Error | null, port: number) => void,
  ) {
    return original.call(this, port, creds, (error, boundPort) => {
      sawCallback = true;
      resolvedBeforeCallback = resolved;
      callback(error, boundPort);
    });
  };

  try {
    const pending = node.serve();
    assert.ok(
      pending instanceof Promise,
      "serve() should return a promise that resolves once the port is bound",
    );
    const done = pending.then(() => {
      resolved = true;
    });
    await done;
    assert.equal(sawCallback, true, "bindAsync callback should have run");
    assert.equal(
      resolvedBeforeCallback,
      false,
      "serve() should resolve from the bindAsync callback, not before it",
    );
    await new Promise<void>((resolve, reject) => {
      const socket = net.connect({ host: "127.0.0.1", port: PORT }, () => {
        socket.end();
        resolve();
      });
      socket.on("error", reject);
    });
  } finally {
    grpc.Server.prototype.bindAsync = original;
    node.server?.forceShutdown();
  }
});
