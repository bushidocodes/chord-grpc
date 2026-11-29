import { parseArgs } from "node:util";
import process from "process";
import readline from "readline";
import { config } from "./config.ts";
import { UserService } from "./UserService.ts";
import { computeIntegerHash, HASH_BIT_LENGTH, withTimeout } from "./utils.ts";

async function hashDryRun(sourceValue: string) {
  try {
    const integerHash = computeIntegerHash(sourceValue);
    console.log(`ID {${integerHash}} computed from hash of {${sourceValue}}`);
  } catch (err) {
    console.error(
      `Error computing hash of ${sourceValue}. Thus, terminating...\n`,
      err,
    );
    return -13;
  }
  return 0;
}

/**
 * Starts an RPC server that receives requests for the Greeter service at the
 * sample server port
 *
 * Takes the following mandatory flags
 * --host       - This node's host name
 * --port       - This node's TCP Port
 *
 * And takes the following optional flags
 * --id         - This node's id
 * --knownHost  - The host name of a node in the cluster
 * --knownPort  - The TCP Port of a node in the cluster
 */
async function main() {
  console.log("This process is your pid " + process.pid);
  const { values } = parseArgs({
    args: process.argv.slice(2),
    options: {
      host: { type: "string" },
      port: { type: "string" },
      knownHost: { type: "string" },
      knownPort: { type: "string" },
      id: { type: "string" },
      hashOnly: { type: "string" },
    },
  });

  if (values.hashOnly) {
    const rc = await hashDryRun(values.hashOnly);
    process.exit(rc);
  }

  const port = values.port !== undefined ? Number(values.port) : undefined;
  const id = values.id !== undefined ? Number(values.id) : undefined;

  // sanitize parameters corresponding to known node
  // + if no known host or port were provided, it is assumed that they are self's
  // + such as when starting a new chord; ie, joining itself
  const knownNodeHost = values.knownHost ?? values.host ?? null;
  const knownNodePort =
    values.knownPort !== undefined ? Number(values.knownPort) : (port ?? null);

  // protect against bad ID inputs
  if (id !== undefined && id > 2 ** HASH_BIT_LENGTH - 1) {
    console.error(
      `Error. Bad ID {${id}} > 2^m-1 {${
        2 ** HASH_BIT_LENGTH - 1
      }}. Terminating...\n`,
    );
    return -13;
  }

  let userServiceNode: UserService;
  try {
    // Construction can throw (missing host/port, #241); the entrypoint owns
    // the catch-and-exit behavior for that, like it does for serve/join.
    userServiceNode = new UserService({
      id,
      host: values.host,
      port,
    });
    // The port has to be bound before join. joinCluster tells the ring
    // about this node, and a peer that dials us first will fail (#277).
    await userServiceNode.serve();
    const knownNode = {
      id: null,
      host: knownNodeHost,
      port: knownNodePort,
    };
    await userServiceNode.joinCluster(knownNode);
  } catch (err) {
    console.error(err);
    process.exit(1);
  }

  if (process.platform === "win32") {
    const rl = readline.createInterface({
      input: process.stdin,
      output: process.stdout,
    });
    rl.on("SIGINT", () => {
      console.log("INT!");
      process.emit("SIGINT" as any);
    });
    rl.on("SIGTERM", () => {
      console.log("TERM!");
      process.emit("SIGTERM" as any);
    });
    process.on("SIGTERM", () => process.kill(process.pid, "SIGINT"));
  }

  // Migrate keys on shutdown, but never hang forever: destructor() makes
  // deadline-less gRPC calls to peers, so if a successor/predecessor is
  // unreachable it would block past docker's 10s SIGKILL window. Bound it with
  // a timeout and exit anyway (issue #176). Exit non-zero when the key
  // handoff did not succeed (issue #274).
  const SHUTDOWN_TIMEOUT_MS = config.shutdownTimeoutMs;
  const gracefulShutdown = async (signal: string) => {
    console.log(`\n\n${signal} caught`);
    let migrated = false;
    try {
      migrated = await withTimeout(
        userServiceNode.destructor(),
        SHUTDOWN_TIMEOUT_MS,
        "Graceful shutdown timed out",
      );
    } catch (err) {
      console.error("Shutdown error:", err);
    }
    console.log(`Exiting process ${process.pid}`);
    process.exit(migrated ? 0 : 1);
  };

  // handle "ctrl + c" as a graceful exit
  process.on("SIGINT", () => gracefulShutdown("User issued ctrl+c (SIGINT)"));
  process.on("SIGTERM", () => gracefulShutdown("SIGTERM"));
}

main();
