"""The cluster size is a parameter, not a constant.

RaftNode computes its majority from its peer list ((N // 2) + 1), and every
launcher takes the number of nodes (`--nodes N`, default 3). These tests
run a FIVE-node cluster at each level:

  * the Raft core, in memory: with five nodes a write commits while two are
    down, and stalls once three are down (no majority);
  * the whole server over real gRPC: five AuctionNodes on real sockets; a
    client keeps bidding with the same token after two nodes are killed,
    the three survivors hold identical state, and a third kill stops writes;
  * the process launcher: LocalCluster(nodes=5) wires every node to the
    other four, on consecutive ports;
  * the chaos harness: "kill_two" takes the majority away whatever the size
    (two of three, three of five).
"""

import datetime

import pytest

from client.auction_client import ClusterClient, ClusterUnavailable
from common import time_conv
from harness import procs
from harness import run as R
from harness.schedule import Fault
from replication.digest import state_digest
from tests.auction_cluster import wait_until
from tests.test_harness import st
from tests.test_harness_run import FakeNode
from tests.test_raft_replication import BOUND, Cluster
from tests.test_serve_grpc import FIRST, grpc_cluster  # noqa: F401 (fixture)

FIVE = ("n1", "n2", "n3", "n4", "n5")
CLOSE = time_conv.dt_to_micros(time_conv.now_utc() + datetime.timedelta(hours=1))


# --- the Raft core ---------------------------------------------------------------------------------


def test_five_in_memory_nodes_commit_with_two_down_and_stall_with_three():
    c = Cluster(n=5).start()
    try:
        leader = c.wait_for_leader()
        others = [n for n in c.ids if n != leader.node_id]

        c.net.drop(others[0])
        c.net.drop(others[1])  # 3 of 5 still reachable: a majority
        committed = leader.propose(b"two-down")
        assert committed.wait(BOUND) and committed.ok

        c.net.drop(others[2])  # 2 of 5: no majority, nothing can commit
        stalled = leader.propose(b"three-down")
        assert not stalled.wait(1.0), "a write committed without a majority"
    finally:
        c.stop()


# --- the whole server, five real gRPC nodes -------------------------------------------------------


def test_five_real_grpc_nodes_survive_two_failures_but_not_three(grpc_cluster):  # noqa: F811
    c = grpc_cluster(ids=FIVE)
    c.boot("n1", **FIRST)
    for nid in FIVE[1:]:
        c.boot(nid)
    assert wait_until(lambda: c.leader() is not None and c.leader().node_id == "n1", 10)

    addrs = [c.client_addr(n) for n in FIVE]
    seller = ClusterClient(addrs, backoff=(0.05, 0.5), give_up_after=6.0)
    bidder = ClusterClient(addrs, backoff=(0.05, 0.5), give_up_after=6.0)
    try:
        assert seller.login("nisarg", "pass").result.success
        assert bidder.login("karan", "pass").result.success
        assert seller.create_auction(1, "clock", CLOSE).result.success
        assert bidder.place_bid(1, 100).result.success
        token = bidder.token

        c.kill("n1")  # the leader
        c.kill("n2")  # and a follower: 3 of 5 left, still a majority
        reply = bidder.place_bid(1, 150)
        assert reply.result.success, reply.result.reason
        assert bidder.token == token  # the replicated session survived

        survivors = ["n3", "n4", "n5"]

        def identical():
            digests = {state_digest(c.nodes[n].state_machine.snapshot()) for n in survivors}
            return len(digests) == 1
        assert wait_until(identical, 10), "the three survivors do not hold the same state"
        assert [b.amount for b in bidder.get_auction(1).bids] == [100, 150]

        c.kill(c.leader().node_id)  # 2 of 5 left: no majority
        with pytest.raises(ClusterUnavailable):
            bidder.place_bid(1, 200)
    finally:
        seller.close()
        bidder.close()


# --- the process launcher ---------------------------------------------------------------------------


def test_node_ids_follow_the_count_and_reject_nonsense():
    assert procs.node_ids(3) == ("n1", "n2", "n3")
    assert procs.node_ids(5) == FIVE
    for bad in (0, procs.MAX_NODES + 1):
        with pytest.raises(ValueError):
            procs.node_ids(bad)


def test_a_five_node_local_cluster_wires_every_node_to_the_other_four(tmp_path):
    c = procs.LocalCluster(str(tmp_path), nodes=5, llm_port=None, base_peer=50081, base_client=50091)

    assert list(c.nodes) == list(FIVE)
    assert c.peer_addrs() == {f"n{i}": f"127.0.0.1:{50080 + i}" for i in range(1, 6)}
    assert c.client_addrs() == [f"127.0.0.1:{50090 + i}" for i in range(1, 6)]
    for nid, node in c.nodes.items():
        peers = node.argv[node.argv.index("--peers") + 1].split(",")
        assert sorted(p.split("=")[0] for p in peers) == sorted(n for n in FIVE if n != nid)


def test_the_default_is_still_three_nodes(tmp_path):
    assert list(procs.LocalCluster(str(tmp_path), llm_port=None).nodes) == ["n1", "n2", "n3"]


# --- the chaos harness -------------------------------------------------------------------------------


class FiveNodes:
    def __init__(self):
        self.nodes = {n: FakeNode() for n in FIVE}


class LeaderIs:
    def __init__(self, leader):
        self.leader = leader

    def poll(self):
        return {n: st(n, "LEADER" if n == self.leader else "FOLLOWER", leader=self.leader) for n in FIVE}


def test_kill_two_takes_the_majority_away_in_a_five_node_cluster():
    c = FiveNodes()
    done = R.inject(c, LeaderIs("n2"), Fault(at=0, action="kill_two", down_for=1, pick=0.0), say=lambda _: None)

    assert len(done) == 3 and done[0] == ("n2", "killed")  # the leader first, then two more
    assert sum(node.state == "up" for node in c.nodes.values()) == 2  # 2 of 5: no majority
    R.heal(c, done, say=lambda _: None)
    assert all(node.state == "up" for node in c.nodes.values())
