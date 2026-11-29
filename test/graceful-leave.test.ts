import assert from "node:assert/strict";
import test from "node:test";
import { NULL_NODE } from "../app/utils.ts";
import { InMemoryNetwork } from "./helpers/in-memory-network.ts";

// Regression test for #274. destructor() already searches the successor list
// for a live peer, but key transfer used finger 0 anyway. When that finger is
// dead and a later successor-list entry is alive, the keys must land on the
// live peer. A null predecessor (normal right after a lazy join) must not be
// installed on that peer: proto3 would deliver it as {id: 0, host: "", port: 0}.

test("graceful leave copies keys to a live successor-list entry when finger 0 is dead", async () => {
  const net = new InMemoryNetwork();
  try {
    const departing = net.createNode(10, 9010);
    const dead = net.createNode(20, 9020);
    const survivor = net.createNode(30, 9030);
    const keptPredecessor = net.createNode(5, 9005);

    const deadNode = dead.encapsulateSelf();
    const survivorNode = survivor.encapsulateSelf();
    departing.fingerTable[0].successor = deadNode;
    departing.successorTable = [deadNode, survivorNode];
    departing.predecessor = { ...NULL_NODE };
    survivor.predecessor = keptPredecessor.encapsulateSelf();

    const hash = 100;
    const userId = 42;
    const insertErr = departing.insertUser({
      user: {
        id: userId,
        displayName: "Ada",
        metadata: {
          primaryHash: hash,
          secondaryHash: 0,
          isPrimaryHash: true,
        },
      },
      edit: false,
    });
    assert.equal(insertErr, null, "local insert should succeed");

    net.crash(dead);

    const handedOff = await departing.destructor();

    const { err, user } = survivor.lookupUser(hash, userId);
    assert.equal(err, null, "keys should be on the live successor");
    assert.equal(user?.id, userId);
    assert.equal(
      Object.keys(departing.userMap).length,
      0,
      "source keys should be dropped only after the survivor acks them",
    );
    assert.equal(handedOff, true, "destructor should report the handoff");
    assert.equal(
      survivor.predecessor.id,
      keptPredecessor.id,
      "a null predecessor must not replace the survivor's predecessor",
    );

    // The in-memory transport copies nulls through, so the wire-mangled form
    // has to be applied directly.
    survivor.adoptPredecessor({ id: 0, host: "", port: 0 });
    assert.equal(
      survivor.predecessor.id,
      keptPredecessor.id,
      "a wire-mangled null predecessor must be ignored",
    );
  } finally {
    net.shutdown();
  }
});
