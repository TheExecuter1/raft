package main

import (
	"fmt"
	"raft/raft"
)


func main() {
	
	cluster := make(map[int]*raft.ConsensusModule)
	for i := 1; i <= 5; i++ {
		peers := []int{}
		for j := 1; j <= 5; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}

		cm := raft.NewConsensusModule(i, peers)
		cluster[i] = cm

		fmt.Printf("Node %d initialized with peers %v\n", i, peers)
		go cm.RunElectionTimer(cluster)
		go cm.RunLeaderHeatbeat(cluster)

	}

	select {}


}