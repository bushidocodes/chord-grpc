import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import test from "node:test";
import path from "path";

// Regression test for #276.
//
// connectHealth hardcoded ssl_target_name_override to "chord-node", so a
// CHORD_TLS_TARGET_NAME that matched the cert SAN made data RPCs succeed and
// `client health` fail. The cert below has only the custom name as a SAN.
// Env is set before app/config.ts loads; node --test runs this file alone.
const TLS_NAME = "custom-chord.example";
process.env.CHORD_TLS_TARGET_NAME = TLS_NAME;

const certsDir = fs.mkdtempSync(path.join(os.tmpdir(), "chord-health-tls-"));
process.env.GRPC_CERTS_DIR = certsDir;

const ROOT = path.resolve(import.meta.dirname, "..");

function openssl(args: string[]) {
  const result = spawnSync("openssl", args, { encoding: "utf8" });
  if (result.status !== 0) {
    throw new Error(
      `openssl ${args[0]} failed: ${result.stderr || result.stdout}`,
    );
  }
}

// SAN is only TLS_NAME — not chord-node — so the old hardcoded override
// fails hostname verification.
function writeServerCert() {
  const caKey = path.join(certsDir, "ca.key");
  const caCert = path.join(certsDir, "ca.crt");
  const serverKey = path.join(certsDir, "server.key");
  const serverCsr = path.join(certsDir, "server.csr");
  const serverCert = path.join(certsDir, "server.crt");
  const extFile = path.join(certsDir, "server.ext");

  openssl(["genrsa", "-out", caKey, "2048"]);
  openssl([
    "req",
    "-new",
    "-x509",
    "-days",
    "1",
    "-key",
    caKey,
    "-subj",
    "/CN=chord-grpc-ca",
    "-out",
    caCert,
  ]);
  openssl(["genrsa", "-out", serverKey, "2048"]);
  openssl([
    "req",
    "-new",
    "-key",
    serverKey,
    "-subj",
    `/CN=${TLS_NAME}`,
    "-out",
    serverCsr,
  ]);
  fs.writeFileSync(extFile, `[v3_req]\nsubjectAltName = DNS:${TLS_NAME}\n`);
  openssl([
    "x509",
    "-req",
    "-days",
    "1",
    "-in",
    serverCsr,
    "-CA",
    caCert,
    "-CAkey",
    caKey,
    "-CAcreateserial",
    "-extfile",
    extFile,
    "-extensions",
    "v3_req",
    "-out",
    serverCert,
  ]);
}

test.after(() => {
  fs.rmSync(certsDir, { recursive: true, force: true });
});

test("connectHealth uses CHORD_TLS_TARGET_NAME for the TLS override", async () => {
  writeServerCert();
  const grpc = await import("@grpc/grpc-js");
  const { config } = await import("../app/config.ts");
  const { HealthImplementation, connectHealth } = await import(
    "../app/health.ts"
  );
  assert.equal(config.tlsTargetName, TLS_NAME);

  const health = new HealthImplementation();
  const server = new grpc.Server();
  server.addService(health.service, health.handlers);
  let client:
    | {
        check: () => Promise<{ status: string }>;
        close: () => void;
      }
    | undefined;
  try {
    const port = await new Promise<number>((resolve, reject) => {
      server.bindAsync(
        "127.0.0.1:0",
        grpc.ServerCredentials.createSsl(
          null,
          [
            {
              private_key: fs.readFileSync(path.join(certsDir, "server.key")),
              cert_chain: fs.readFileSync(path.join(certsDir, "server.crt")),
            },
          ],
          false,
        ),
        (err, boundPort) => (err ? reject(err) : resolve(boundPort)),
      );
    });
    client = connectHealth({ host: "127.0.0.1", port });
    const res = await client.check();
    assert.equal(res.status, "SERVING");
  } finally {
    client?.close();
    server.forceShutdown();
  }
});

test("dev keys stay out of images and Compose publishes on loopback", () => {
  const ignore = fs.readFileSync(path.join(ROOT, ".dockerignore"), "utf8");
  assert.match(
    ignore,
    /(^|\n)certs\/?(\n|$)/,
    "certs/ must be excluded from the Docker build context",
  );

  const compose = fs.readFileSync(
    path.join(ROOT, "docker-compose.yml"),
    "utf8",
  );
  assert.match(compose, /"127\.0\.0\.1:8440:1337"/);
  assert.match(compose, /"127\.0\.0\.1:1337:1337"/);
  const mounts = compose.match(/\.\/certs:\/home\/node\/certs:ro/g) ?? [];
  assert.equal(
    mounts.length,
    3,
    "node_primary, node_secondary, and web should mount certs read-only",
  );
});
