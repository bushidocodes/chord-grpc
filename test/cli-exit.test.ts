import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import path from "path";
import { chordProto } from "../app/proto.ts";

// Regression tests for #277.
//
// lookup and remove passed a callback into the promisified client. That
// returns the raw call, not a promise, so the method settled before the RPC
// finished. connectHealth opened a channel it neither cached nor closed.
// The CLI must wait for the call and then release every channel it opened.

process.env.GRPC_CERTS_DIR = path.resolve(
  import.meta.dirname,
  "./no-such-certs-dir",
);

const { Client } = await import("../client/common.ts");
const { closeAllClients } = await import("../app/utils.ts");
const { connectHealth } = await import("../app/health.ts");

const ROOT = path.resolve(import.meta.dirname, "..");
const CLI = path.join(ROOT, "client/client.ts");

function runCli(args: string[], timeoutMs = 8000) {
  const child = spawn(process.execPath, [CLI, ...args], {
    cwd: ROOT,
    env: { ...process.env, GRPC_CERTS_DIR: process.env.GRPC_CERTS_DIR },
  });
  let stdout = "";
  let stderr = "";
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    stdout += chunk;
  });
  child.stderr.on("data", (chunk) => {
    stderr += chunk;
  });

  let settled = false;
  const exit = new Promise<{
    code: number | null;
    stdout: string;
    stderr: string;
  }>((resolve, reject) => {
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      child.kill("SIGKILL");
      reject(
        new Error(
          `CLI (${args.join(" ")}) did not exit within ${timeoutMs}ms\nstdout: ${stdout}\nstderr: ${stderr}`,
        ),
      );
    }, timeoutMs);
    // 'close' fires after stdio is flushed, so the captured output is complete.
    child.on("close", (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
    child.on("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(err);
    });
  });
  exit.catch(() => {});
  return { child, exit };
}

function releaseClient(client: { close?: () => void }) {
  if (typeof client.close === "function") client.close();
  else closeAllClients();
}

async function holdingServer(method: "lookup" | "remove") {
  const server = new grpc.Server();
  let release: (err: null, value: object) => void = () => {};
  const received = new Promise<void>((resolve) => {
    server.addService(chordProto.Node.service, {
      [method](_call: unknown, callback: (err: null, value: object) => void) {
        release = callback;
        resolve();
      },
    } as grpc.UntypedServiceImplementation);
  });
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync(
      "127.0.0.1:0",
      grpc.ServerCredentials.createInsecure(),
      (err, boundPort) => (err ? reject(err) : resolve(boundPort)),
    );
  });
  return {
    server,
    port,
    received,
    respond: (value: object) => release(null, value),
  };
}

test("connectHealth reuses one channel per host:port and can close it", () => {
  const a = connectHealth({ host: "health-cache-test", port: 1111 });
  const b = connectHealth({ host: "health-cache-test", port: 1111 });
  assert.equal(
    a,
    b,
    "same host:port should return the identical health client",
  );
  assert.equal(typeof a.close, "function");
  const other = connectHealth({ host: "health-cache-test", port: 2222 });
  assert.notEqual(a, other);
  a.close();
  const reopened = connectHealth({ host: "health-cache-test", port: 1111 });
  assert.notEqual(
    a,
    reopened,
    "close() should drop the cached channel so the next call reconnects",
  );
  reopened.close();
  other.close();
  // Closing twice must not throw or resurrect a closed channel.
  a.close();
});

test("lookup stays pending until the server responds", async () => {
  const held = await holdingServer("lookup");
  const client = new Client("127.0.0.1", held.port);
  let settled = false;
  const done = client.lookup({ id: 7 }).then(() => {
    settled = true;
  });
  try {
    await held.received;
    assert.equal(
      settled,
      false,
      "lookup resolved before the server answered the RPC",
    );
    held.respond({ id: 7, displayName: "held" });
    await done;
    assert.equal(settled, true);
  } finally {
    releaseClient(client);
    held.server.forceShutdown();
  }
});

test("remove stays pending until the server responds", async () => {
  const held = await holdingServer("remove");
  const client = new Client("127.0.0.1", held.port);
  let settled = false;
  const done = client.remove({ id: 7 }).then(() => {
    settled = true;
  });
  try {
    await held.received;
    assert.equal(
      settled,
      false,
      "remove resolved before the server answered the RPC",
    );
    held.respond({});
    await done;
    assert.equal(settled, true);
  } finally {
    releaseClient(client);
    held.server.forceShutdown();
  }
});

test("CLI health exits non-zero when the node is down", {
  timeout: 15_000,
}, async () => {
  const { child, exit } = runCli([
    "health",
    "--host",
    "127.0.0.1",
    "--port",
    "39991",
  ]);
  try {
    const result = await exit;
    assert.equal(result.code, 1);
    assert.match(result.stderr, /Health check failed/);
  } finally {
    child.kill("SIGKILL");
  }
});

test("CLI lookup prints the user and then exits", {
  timeout: 15_000,
}, async () => {
  const server = new grpc.Server();
  server.addService(chordProto.Node.service, {
    lookup(_call: unknown, callback: (err: null, user: object) => void) {
      callback(null, { id: 7, displayName: "held" });
    },
  } as grpc.UntypedServiceImplementation);
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync(
      "127.0.0.1:0",
      grpc.ServerCredentials.createInsecure(),
      (err, boundPort) => (err ? reject(err) : resolve(boundPort)),
    );
  });
  const { child, exit } = runCli([
    "lookup",
    "--host",
    "127.0.0.1",
    "--port",
    String(port),
    "--id",
    "7",
  ]);
  try {
    const result = await exit;
    assert.equal(result.code, 0);
    assert.match(result.stdout, /User found/);
    assert.match(result.stdout, /held/);
  } finally {
    child.kill("SIGKILL");
    server.forceShutdown();
  }
});
