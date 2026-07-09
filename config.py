import hashlib

INITIAL_BALANCE = 100
NETWORK_DELAY = 3 # seconds
BACKLOG = 5
BUF_SIZE = 65536

def sha256_hex(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()

NODES_CFG = {
    "1": {"host": "127.0.0.1", "port": 5001},
    "2": {"host": "127.0.0.1", "port": 5002},
    "3": {"host": "127.0.0.1", "port": 5003},
    "4": {"host": "127.0.0.1", "port": 5004},
    "5": {"host": "127.0.0.1", "port": 5005},
}