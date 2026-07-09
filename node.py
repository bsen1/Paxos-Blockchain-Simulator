import argparse
import json
import os
import random
import socket
import threading
import time
from typing import Dict, Optional

from config import NODES_CFG, NETWORK_DELAY, BACKLOG, BUF_SIZE, sha256_hex
from structures import Block, Blockchain, AccountTable, PaxosSlot, Ballot


class Node:
    def __init__(self, node_id: int, nodes_cfg: dict, data_dir: str):
        self.node_id = node_id
        self.nodes_cfg = nodes_cfg  # dict[str node_id -> {host, port}]
        self.host = nodes_cfg[str(node_id)]["host"]
        self.port = nodes_cfg[str(node_id)]["port"]

        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)

        self.node_ids = [int(n) for n in nodes_cfg.keys()]

        self.blockchain = Blockchain()
        self.accounts = AccountTable(self.node_ids)
        self.slots: Dict[int, PaxosSlot] = {}
        self.seq_counters: Dict[int, int] = {}  # depth -> next seq

        self.alive = True  # for failProcess / fixProcess
        self.lock = threading.Lock()

        # networking
        self.server_socket: Optional[socket.socket] = None
        self.server_thread: Optional[threading.Thread] = None

        self.load_state()

    # Persistence
    def blockchain_path(self) -> str:
        return os.path.join(self.data_dir, "blockchain.json")

    def accounts_path(self) -> str:
        return os.path.join(self.data_dir, "accounts.json")

    def load_state(self):
        # blockchain
        try:
            with open(self.blockchain_path(), "r") as f:
                self.blockchain = Blockchain.from_list(json.load(f))
        except FileNotFoundError:
            self.blockchain = Blockchain()

        # accounts
        try:
            with open(self.accounts_path(), "r") as f:
                self.accounts = AccountTable.from_dict(json.load(f))
        except FileNotFoundError:
            self.accounts = AccountTable(self.node_ids)

    def save_state(self):
        with open(self.blockchain_path(), "w") as f:
            json.dump(self.blockchain.to_list(), f, indent=2)
        with open(self.accounts_path(), "w") as f:
            json.dump(self.accounts.to_dict(), f, indent=2)

    # Nonce & Blocks
    def make_block(self, depth: int, sender: int, receiver: int, amount: int) -> Block:
        prev_hash = self.blockchain.last_hash()
        base_str = f"{sender},{receiver},{amount}|"

        while True:
            nonce = "".join(random.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(8))
            h = sha256_hex(f"{base_str}{nonce}|{prev_hash}")
            if h[-1] in "01234":
                print(f"[Node {self.node_id}] Found nonce={nonce} with block_hash={h}")
                return Block(depth, sender, receiver, amount, nonce, prev_hash, h, decided=False)


    # Paxos acceptor handlers (RPC)
    def get_slot(self, depth: int) -> PaxosSlot:
        if depth not in self.slots:
            self.slots[depth] = PaxosSlot()
        return self.slots[depth]

    def handle_prepare(self, ballot: Ballot, depth: int) -> dict:
        with self.lock:
            if not self.alive:
                # crashed: ignore
                return {"type": "PROMISE", "ok": False}

            # Reject stale depth
            current_depth = self.blockchain.depth()
            if depth < current_depth:
                print(
                    f"[Node {self.node_id}] REJECT prepare for stale depth={depth}, "
                    f"current depth={current_depth}"
                )
                return {"type": "PROMISE", "ok": False}

            slot = self.get_slot(depth)
            if slot.promised_ballot is None or ballot > slot.promised_ballot:
                slot.promised_ballot = ballot
                print(f"[Node {self.node_id}] PROMISE for node {ballot[1]}")
                resp = {
                    "type": "PROMISE",
                    "ok": True,
                    "ballot": ballot,
                    "accepted_ballot": slot.accepted_ballot,
                    "accepted_block": slot.accepted_block.to_dict()
                    if slot.accepted_block
                    else None,
                }
            else:
                print(
                    f"[Node {self.node_id}] REJECT prepare from node {ballot[1]}, "
                    f"already promised={slot.promised_ballot}"
                )
                resp = {"type": "PROMISE", "ok": False}
        return resp

    def handle_accept(self, ballot: Ballot, depth: int, block_dict: dict) -> dict:
        with self.lock:
            if not self.alive:
                return {"type": "ACCEPTED", "ok": False}

            # Reject stale depth
            current_depth = self.blockchain.depth()
            if depth < current_depth:
                print(
                    f"[Node {self.node_id}] REJECT accept for stale depth={depth}, "
                    f"current depth={current_depth}"
                )
                return {"type": "ACCEPTED", "ok": False}

            slot = self.get_slot(depth)
            if slot.promised_ballot is not None and ballot < slot.promised_ballot:
                print(
                    f"[Node {self.node_id}] REJECT accept from node {ballot[1]}, "
                    f"promised={slot.promised_ballot}"
                )
                return {"type": "ACCEPTED", "ok": False}

            # accept
            block = Block.from_dict(block_dict)
            slot.accepted_ballot = ballot
            slot.accepted_block = block
            print(f"[Node {self.node_id}] ACCEPTED ballot from node {ballot[1]} depth={depth}")
            # persist tentative block
            idx = depth - 1
            if depth <= self.blockchain.depth():
                self.blockchain.blocks[idx] = block
            else:
                self.blockchain.append_block(block)
    
            self.save_state()
            return {"type": "ACCEPTED", "ok": True}

    def handle_decide(self, depth: int, block_dict: dict):
        with self.lock:
            if not self.alive:
                return

            decided_block = Block.from_dict(block_dict)
            idx = depth - 1  # depth is 1-based, list index is 0-based

            if depth <= self.blockchain.depth():
                # We already have a block at this depth.
                existing = self.blockchain.blocks[idx]
                if existing.decided:
                    # Already decided, nothing to do.
                    return
                # Overwrite with decided version from leader (to be safe).
                self.blockchain.blocks[idx] = decided_block
            else:
                # No block at this depth yet, append it.
                self.blockchain.append_block(decided_block)

            # Now mark as decided and apply transaction if not already accounted for.
            block = self.blockchain.blocks[idx]
            
            block.decided = True
            ok = self.accounts.apply_transaction(
                block.sender, block.receiver, block.amount
            )
            if not ok:
                print(
                    f"[Node {self.node_id}] WARNING: insufficient funds when deciding "
                    f"depth={depth}, tx=({block.sender}->{block.receiver},{block.amount})"
                )
            self.save_state()
            print(
                f"[Node {self.node_id}] DECIDED block at depth={depth}, "
                f"tx=({block.sender}->{block.receiver},{block.amount})"
            )


    def handle_sync_request(self) -> dict:
        """Return our current blockchain and accounts for recovery."""
        with self.lock:
            return {
                "type": "SYNC_RESPONSE",
                "ok": True,
                "depth": self.blockchain.depth(),
                "blockchain": self.blockchain.to_list(),
                "accounts": self.accounts.to_dict(),
            }


    # Networking helpers
    def send_request(self, target_id: int, payload: dict) -> Optional[dict]:
        if target_id == self.node_id:
            # local RPC optimization
            mtype = payload.get("type")
            if mtype == "PREPARE":
                return self.handle_prepare(tuple(payload["ballot"]), payload["depth"])
            elif mtype == "ACCEPT":
                return self.handle_accept(
                    tuple(payload["ballot"]), payload["depth"], payload["block"]
                )
            elif mtype == "DECIDE":
                self.handle_decide(payload["depth"], payload["block"])
                return None
            elif mtype == "SYNC_REQUEST":
                return self.handle_sync_request()
            return None

        cfg = self.nodes_cfg[str(target_id)]
        host, port = cfg["host"], cfg["port"]
        time.sleep(NETWORK_DELAY)
        try:
            with socket.create_connection((host, port), timeout=10) as sock:
                data = json.dumps(payload).encode("utf-8")
                sock.sendall(data)
                # PREPARE, ACCEPT, and SYNC_REQUEST expect a reply, DECIDE does not
                if payload["type"] in ("PREPARE", "ACCEPT", "SYNC_REQUEST"):
                    resp_bytes = sock.recv(BUF_SIZE)
                    if not resp_bytes:
                        return None
                    resp = json.loads(resp_bytes.decode("utf-8"))
                    return resp
                else:
                    return None
        
        except ConnectionRefusedError:
            #print(f"[Node {self.node_id}] Warning: node {target_id} is down or not reachable.")
            return None
        except TimeoutError:
            print(f"[Node {self.node_id}] Warning: timeout talking to node {target_id}.")
            return None
        except Exception:
            print(f"[Node {self.node_id}] Warning: unexpected error talking to node {target_id}.")
            return None

    # Server loop
    def start_server(self):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(BACKLOG)
        print(f"[Node {self.node_id}] Listening on {self.host}:{self.port}")

        def accept_loop():
            while True:
                try:
                    conn, addr = self.server_socket.accept()
                except OSError:
                    break  # socket closed
                threading.Thread(
                    target=self.handle_connection, args=(conn, addr), daemon=True
                ).start()

        self.server_thread = threading.Thread(target=accept_loop, daemon=True)
        self.server_thread.start()

    def handle_connection(self, conn: socket.socket, addr):
        try:
            data = conn.recv(BUF_SIZE)
            if not data:
                conn.close()
                return
            msg = json.loads(data.decode("utf-8"))
            mtype = msg.get("type")
            if not self.alive:
                # crashed: ignore
                conn.close()
                return

            if mtype == "PREPARE":
                resp = self.handle_prepare(tuple(msg["ballot"]), msg["depth"])
                conn.sendall(json.dumps(resp).encode("utf-8"))
            elif mtype == "ACCEPT":
                resp = self.handle_accept(
                    tuple(msg["ballot"]), msg["depth"], msg["block"]
                )
                conn.sendall(json.dumps(resp).encode("utf-8"))
            elif mtype == "DECIDE":
                self.handle_decide(msg["depth"], msg["block"])
                # no response needed
            elif mtype == "SYNC_REQUEST":
                resp = self.handle_sync_request()
                conn.sendall(json.dumps(resp).encode("utf-8"))
            conn.close()
        except Exception:
            print(f"[Node {self.node_id}] Warning: error while handling incoming request.")
            conn.close()


    # Paxos proposer
    def get_next_seq(self, depth: int) -> int:
        self.seq_counters.setdefault(depth, 0)
        self.seq_counters[depth] += 1
        return self.seq_counters[depth]

    def run_paxos_for_transaction(self, sender: int, receiver: int, amount: int):
        if not self.alive:
            print(f"[Node {self.node_id}] ERROR: Cannot run Paxos, process is failed. Use fixProcess first.")
            return

        depth = self.blockchain.depth() + 1
        seq = self.get_next_seq(depth)
        ballot: Ballot = (seq, self.node_id, depth)
        print(f"[Node {self.node_id}] Starting Paxos for depth={depth}, leader=node {ballot[1]}")

        # Phase 1: PREPARE
        promises_ok = 0
        highest_accepted_ballot: Optional[Ballot] = None
        highest_accepted_block: Optional[Block] = None

        for nid in self.node_ids:
            payload = {"type": "PREPARE", "ballot": ballot, "depth": depth}
            resp = self.send_request(nid, payload)
            if not resp or resp.get("type") != "PROMISE":
                continue
            if resp.get("ok"):
                promises_ok += 1
                ab = resp.get("accepted_ballot")
                ab_block = resp.get("accepted_block")
                if ab and ab_block:
                    ab_tuple = tuple(ab)
                    if (
                        highest_accepted_ballot is None
                        or ab_tuple > highest_accepted_ballot
                    ):
                        highest_accepted_ballot = ab_tuple
                        highest_accepted_block = Block.from_dict(ab_block)

        total_nodes = len(self.node_ids)
        print(f"[Node {self.node_id}] PREPARE phase: promises_ok={promises_ok}/{total_nodes}")

        if promises_ok <= total_nodes // 2:
            print(
                f"[Node {self.node_id}] Not enough promises ({promises_ok}) "
                f"for majority of {total_nodes}"
            )
            return

        # Choose value
        if highest_accepted_block:
            block_to_propose = highest_accepted_block
            print(
                f"[Node {self.node_id}] Using previously accepted block at depth={depth}"
            )
        else:
            # Create new block with nonce
            block_to_propose = self.make_block(depth, sender, receiver, amount)

        # Phase 2: ACCEPT
        accepts_ok = 0
        for nid in self.node_ids:
            payload = {
                "type": "ACCEPT",
                "ballot": ballot,
                "depth": depth,
                "block": block_to_propose.to_dict(),
            }
            resp = self.send_request(nid, payload)
            if resp and resp.get("type") == "ACCEPTED" and resp.get("ok"):
                accepts_ok += 1

        print(f"[Node {self.node_id}] ACCEPT phase: accepts_ok={accepts_ok}/{total_nodes}")

        if accepts_ok <= total_nodes // 2:
            print(
                f"[Node {self.node_id}] Not enough ACCEPTED ({accepts_ok}) "
                f"for majority of {total_nodes}"
            )
            return

        # DECIDE
        print(
            f"[Node {self.node_id}] Achieved majority ACCEPTED={accepts_ok} "
            f"for depth={depth}, sending DECIDE"
        )
        block_to_propose.decided = True

        # Leader decides locally
        with self.lock:
            # if we already added tentative copy, replace last
            idx = depth - 1
            if self.blockchain.depth() > idx:
                self.blockchain.blocks[idx] = block_to_propose
            else:
                self.blockchain.append_block(block_to_propose)
            ok = self.accounts.apply_transaction(
                block_to_propose.sender,
                block_to_propose.receiver,
                block_to_propose.amount,
            )
            if not ok:
                print(
                    f"[Node {self.node_id}] WARNING: insufficient funds at DECIDE "
                    f"for local leader"
                )
            self.save_state()

        print(f"[Node {self.node_id}] moneyTransfer SUCCESS: {sender} -> {receiver} amount={amount}")

        # Send DECIDE to others
        for nid in self.node_ids:
            if nid == self.node_id:
                continue
            payload = {
                "type": "DECIDE",
                "depth": depth,
                "block": block_to_propose.to_dict(),
            }
            self.send_request(nid, payload)


        # Recovery / sync
    def sync_from_others(self):
        # After a crash, pull the best blockchain and accounts from peers.

        # Our current state
        local_depth = self.blockchain.depth()
        local_decided = sum(1 for b in self.blockchain.blocks if b.decided)

        best_depth = local_depth
        best_decided = local_decided
        best_chain = None
        best_accounts = None

        for nid in self.node_ids:
            if nid == self.node_id:
                continue

            payload = {"type": "SYNC_REQUEST"}
            resp = self.send_request(nid, payload)

            if not resp or resp.get("type") != "SYNC_RESPONSE" or not resp.get("ok"):
                continue

            depth = resp.get("depth", 0)
            chain_list = resp.get("blockchain")
            accounts_dict = resp.get("accounts")

            # Reconstruct to count decided flags
            remote_bc = Blockchain.from_list(chain_list)
            remote_decided = sum(1 for b in remote_bc.blocks if b.decided)
            remote_depth = depth

            # Prefer strictly "more up-to-date" states
            if (remote_depth > best_depth) or (
                remote_depth == best_depth and remote_decided > best_decided
            ):
                best_depth = remote_depth
                best_decided = remote_decided
                best_chain = chain_list
                best_accounts = accounts_dict

        if best_chain is not None and best_accounts is not None:
            with self.lock:
                print(
                    f"[Node {self.node_id}] Syncing from peer, "
                    f"new depth={best_depth}, decided_blocks={best_decided}"
                )
                self.blockchain = Blockchain.from_list(best_chain)
                self.accounts = AccountTable.from_dict(best_accounts)
                self.save_state()
        else:
            print(
                f"[Node {self.node_id}] No better peer state found during sync "
            )


    # Commands
    def cmd_money_transfer(self, debit: int, credit: int, amount: int):
        if debit != self.node_id:
            print(
                f"[Node {self.node_id}] Error: debit node must be this node "
                f"({self.node_id})"
            )
            return
        
        if debit == credit:
            print(f"[Node {self.node_id}] Error: Cannot transfer money to self")
            return
        
        if credit not in self.node_ids:
            print(f"[Node {self.node_id}] Error: invalid receiver node id {credit}")
            return
        
        if amount <= 0:
            print("[Error] Amount must be positive")
            return

        with self.lock:
            if self.accounts.balances.get(debit, 0) < amount:
                print("[Error] Insufficient funds at this node")
                return

        self.run_paxos_for_transaction(debit, credit, amount)

    def cmd_fail_process(self):
        with self.lock:
            self.alive = False
        print(f"[Node {self.node_id}] Process FAILED (simulated).")

    def cmd_fix_process(self):
        with self.lock:
            # reload state from disk to simulate restart
            self.load_state()
            self.alive = True
        print(f"[Node {self.node_id}] Process FIXED (restarted from disk).")

        # try to catch up from peers
        self.sync_from_others()

    def cmd_print_blockchain(self):
        with self.lock:
            self.blockchain.print_chain()

    def cmd_print_balance(self):
        with self.lock:
            self.accounts.print_balances()

    # CLI loop
    def repl(self):
        print(
            f"[Node {self.node_id}] Ready for commands. "
            f"Commands: moneyTransfer, failProcess, fixProcess, "
            f"printBlockchain, printBalance, quit"
        )
        while True:
            try:
                line = input("> ").strip()
            except EOFError:
                break
            if not line:
                continue
            parts = line.split()
            cmd = parts[0]

            # If process is failed, only allow fixProcess and quit
            if not self.alive and cmd not in ("fixProcess", "quit"):
                print(f"[Node {self.node_id}] Process is failed. Only 'fixProcess' or 'quit' are allowed.")
                continue

            if cmd == "moneyTransfer":
                if len(parts) != 4:
                    print("Usage: moneyTransfer <debit> <credit> <amount>")
                    continue
                debit = int(parts[1])
                credit = int(parts[2])
                amount = int(parts[3])
                self.cmd_money_transfer(debit, credit, amount)

            elif cmd == "failProcess":
                self.cmd_fail_process()

            elif cmd == "fixProcess":
                self.cmd_fix_process()

            elif cmd == "printBlockchain":
                self.cmd_print_blockchain()

            elif cmd == "printBalance":
                self.cmd_print_balance()

            elif cmd == "quit":
                print(f"[Node {self.node_id}] Shutting down.")
                break
            else:
                print("Unknown command.")

        if self.server_socket:
            self.server_socket.close()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, required=True, help="Node id (1-5)")

    args = parser.parse_args()

    nodes_cfg = NODES_CFG

    node_data_dir = f"data/node{args.id}"
    node = Node(args.id, nodes_cfg, node_data_dir)
    node.start_server()

    node.sync_from_others()

    node.repl()

if __name__ == "__main__":
    main()
