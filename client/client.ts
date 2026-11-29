import { parseArgs } from "node:util";
import { Client, type EditArgs, type InsertArgs } from "./common.ts";

const VALID_COMMANDS =
  "lookup, insert, edit, remove, bulkInsert, summary, health, fingerTable, predecessor, successor";

async function main() {
  const { values, positionals } = parseArgs({
    args: process.argv.slice(2),
    options: {
      host: { type: "string" },
      port: { type: "string" },
      id: { type: "string" },
      path: { type: "string" },
      reputation: { type: "string" },
      creationDate: { type: "string" },
      displayName: { type: "string" },
      lastAccessDate: { type: "string" },
      websiteUrl: { type: "string" },
      location: { type: "string" },
      aboutMe: { type: "string" },
      views: { type: "string" },
      upVotes: { type: "string" },
      downVotes: { type: "string" },
      profileImageUrl: { type: "string" },
      accountId: { type: "string" },
    },
    allowPositionals: true,
  });
  const command = positionals[0];

  if (!command) {
    console.error("Usage: node client.ts <command> [options]");
    console.error(`Valid commands: ${VALID_COMMANDS}`);
    process.exit(1);
  }

  const host: string = values.host || "localhost";
  const port: number = values.port ? Number(values.port) : 8440;
  const client = new Client(host, port);

  // parseArgs yields string values for all options; coerce numerics at this
  // boundary. insert()/edit() validate id and (for edit) the at-least-one-field
  // rule at runtime.
  const num = (v: string | undefined) =>
    v !== undefined ? Number(v) : undefined;

  // Await the command, then close. Open chord and health channels otherwise
  // outlive the command (#277). process.exit() inside a command skips this,
  // which is fine: the process is already gone.
  try {
    switch (command) {
      case "lookup":
        await client.lookup({ id: num(values.id) });
        break;
      case "remove":
        await client.remove({ id: num(values.id) });
        break;
      case "bulkInsert":
        await client.bulkInsert({ path: values.path });
        break;
      case "insert":
        await client.insert({
          ...values,
          id: Number(values.id),
          reputation: num(values.reputation),
          views: num(values.views),
          upVotes: num(values.upVotes),
          downVotes: num(values.downVotes),
          accountId: num(values.accountId),
        } as unknown as InsertArgs);
        break;
      case "edit":
        await client.edit({
          ...values,
          id: Number(values.id),
          reputation: num(values.reputation),
          views: num(values.views),
          upVotes: num(values.upVotes),
          downVotes: num(values.downVotes),
          accountId: num(values.accountId),
        } as unknown as EditArgs);
        break;
      case "summary":
        await client.summary();
        break;
      case "health":
        await client.health();
        break;
      case "fingerTable":
        await client.fingerTable();
        break;
      case "predecessor":
        await client.predecessor();
        break;
      case "successor":
        await client.successor();
        break;
      default:
        console.error(`Unknown command: "${command}"`);
        console.error(`Valid commands: ${VALID_COMMANDS}`);
        process.exitCode = 1;
    }
  } finally {
    client.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
