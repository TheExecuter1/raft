raft/
│
├── go.mod
├── main.go                // test harness (cluster startup)
│
├── raft/
│   ├── types.go           // shared types & enums
│   ├── raft.go            // core Raft struct
│
│   ├── election.go        // Part 1: elections
│   ├── rpc.go             // RPC structs + handlers
│   ├── transport.go       // networking (net/rpc)
│
│   ├── log.go             // Part 2: log replication
│   ├── persistence.go     // Part 3: stable storage
│   └── snapshot.go        // Part 4: snapshots
│
└── README.md
