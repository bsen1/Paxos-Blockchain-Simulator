# Paxos Blockchain Simulator

A local Python simulator for a five-node blockchain network that uses Paxos-style consensus to agree on money transfer blocks. Each node runs as its own process, communicates over TCP sockets, and persists its blockchain and account balances to JSON files.

## Features

- Five local nodes configured on ports `5001` through `5005`
- Paxos prepare, accept, and decide phases for transaction consensus
- Simple proof-of-work style nonce generation for each block
- Persistent per-node blockchain and account state in `data/node*/`
- Interactive commands for transfers, failures, recovery, and inspection
- Recovery sync that lets a repaired node catch up from peer state

## Project Structure

```text
.
├── config.py              # Network config, constants, and SHA-256 helper
├── node.py                # Node server, CLI, networking, Paxos, and persistence
├── structures.py          # Block, blockchain, accounts, and Paxos slot classes
└── data/
    ├── node1/
    ├── node2/
    ├── node3/
    ├── node4/
    └── node5/             # Persisted blockchain.json and accounts.json files
```

## Requirements

- Python 3.10 or newer
- No external Python packages are required

## Getting Started

Open five terminal windows from the project root and start one node in each terminal:

```bash
python3 node.py --id 1
python3 node.py --id 2
python3 node.py --id 3
python3 node.py --id 4
python3 node.py --id 5
```

Each node listens on `127.0.0.1` using the port assigned in `config.py`.

## Interactive Commands

Run commands inside any node terminal after it starts.

### Transfer Money

```text
moneyTransfer <debit> <credit> <amount>
```

Example from node 1:

```text
moneyTransfer 1 2 10
```

The debit account must match the node where the command is entered. For example, node 1 can initiate transfers from account 1, node 2 can initiate transfers from account 2, and so on.

### Simulate a Failed Process

```text
failProcess
```

Marks the current node as failed. A failed node ignores incoming consensus messages and only accepts `fixProcess` or `quit`.

### Recover a Failed Process

```text
fixProcess
```

Reloads the node's saved state from disk, marks the process alive again, and attempts to sync with peers.

### Print Local Blockchain

```text
printBlockchain
```

Displays the current node's blockchain, including each block's depth, transaction, nonce, previous hash, block hash, and decided status.

### Print Local Balances

```text
printBalance
```

Displays the current node's account balances.

### Quit

```text
quit
```

Stops the current node process.

## Persistent Data

Each node stores its local state in:

- `data/nodeX/blockchain.json`
- `data/nodeX/accounts.json`

These files are loaded when a node starts and updated after consensus decisions or accepted tentative blocks. If you want to start from a clean simulation, clear or replace the JSON files in each `data/node*/` directory.

## Configuration

Network and simulation settings live in `config.py`:

- `INITIAL_BALANCE`: starting account balance for each node
- `NETWORK_DELAY`: artificial delay before sending network requests
- `BACKLOG`: socket listen backlog
- `BUF_SIZE`: socket receive buffer size
- `NODES_CFG`: host and port mapping for all five nodes

## Notes

- This project is intended for local experimentation and coursework-style consensus simulation.
- Nodes communicate using JSON messages over TCP sockets.
- A transaction is committed once a proposer receives a majority of promises and accepted responses.
- Account balances are updated when a block is decided.
