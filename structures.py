from typing import Dict, List, Optional, Tuple

from config import INITIAL_BALANCE

Ballot = Tuple[int, int, int]  # (seq, pid, depth)

class Block:
    def __init__(self, depth: int, sender: int, receiver: int, amount: int, nonce: str,
    prev_hash: str, block_hash: str, decided: bool = False):
        self.depth = depth
        self.sender = sender
        self.receiver = receiver
        self.amount = amount
        self.nonce = nonce
        self.prev_hash = prev_hash
        self.block_hash = block_hash
        self.decided = decided

    def to_dict(self) -> dict:
        return {
            "depth": self.depth,
            "sender": self.sender,
            "receiver": self.receiver,
            "amount": self.amount,
            "nonce": self.nonce,
            "prev_hash": self.prev_hash,
            "block_hash": self.block_hash,
            "decided": self.decided,
        }

    @staticmethod
    def from_dict(d: dict) -> "Block":
        return Block(
            depth=d["depth"],
            sender=d["sender"],
            receiver=d["receiver"],
            amount=d["amount"],
            nonce=d["nonce"],
            prev_hash=d["prev_hash"],
            block_hash=d["block_hash"],
            decided=d.get("decided", False),
        )


class Blockchain:
    def __init__(self):
        self.blocks: List[Block] = []

    def last_hash(self) -> str:
        if not self.blocks:
            return "0" * 64
        return self.blocks[-1].block_hash

    def depth(self) -> int:
        return len(self.blocks)

    def append_block(self, block: Block):
        self.blocks.append(block)

    def to_list(self) -> List[dict]:
        return [b.to_dict() for b in self.blocks]

    @staticmethod
    def from_list(lst: List[dict]) -> "Blockchain":
        bc = Blockchain()
        for d in lst:
            bc.append_block(Block.from_dict(d))
        return bc

    def print_chain(self):
        print("Blockchain:")
        if not self.blocks:
            print("  (empty)")
            return
        for b in self.blocks:
            status = "DECIDED" if b.decided else "TENTATIVE"
            print(
                f"  depth={b.depth}, tx=({b.sender}->{b.receiver}, {b.amount}), "
                f"nonce={b.nonce}, prev_hash={b.prev_hash[:8]}..., "
                f"hash={b.block_hash[:8]}..., status={status}"
            )


# Accounts
class AccountTable:
    def __init__(self, node_ids: List[int]):
        self.balances: Dict[int, int] = {nid: INITIAL_BALANCE for nid in node_ids}

    def apply_transaction(self, sender: int, receiver: int, amount: int) -> bool:
        if self.balances.get(sender, 0) < amount:
            return False
        self.balances[sender] -= amount
        self.balances[receiver] += amount
        return True

    def to_dict(self) -> dict:
        return self.balances

    @staticmethod
    def from_dict(d: dict) -> "AccountTable":
        at = AccountTable([])
        at.balances = {int(k): v for k, v in d.items()}
        return at

    def print_balances(self):
        print("Balances:")
        for nid in sorted(self.balances.keys()):
            print(f"  Node {nid}: ${self.balances[nid]}")



# Paxos State
class PaxosSlot:

    def __init__(self):
        self.promised_ballot: Optional[Ballot] = None
        self.accepted_ballot: Optional[Ballot] = None
        self.accepted_block: Optional[Block] = None
