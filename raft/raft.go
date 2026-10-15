package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type ConsensusModule struct {
	mu sync.Mutex

	id                  int
	peers               []int
	currentTerm         int
	votedFor            int
	state               State
	randElectionTimeout time.Duration
	lastElectionReset   time.Time
}

type VoteRequest struct {
	Term        int
	CandidateId int
}

type VoteReply struct {
	Term        int
	VoteGranted bool
}

type HeartBeatReq struct {
	Term     int
	LeaderId int
}

type HeartBeatReply struct {
	Term    int
	Success bool
}

// type Election interface{
// 	StartElection()
// 	SyncVoteRequest(request VoteRequest) VoteReply
// }

func NewConsensusModule(id int, peers []int) *ConsensusModule {

	return &ConsensusModule{
		id:                  id,
		peers:               peers,
		currentTerm:         0,
		votedFor:            -1,
		state:               Follower,
		lastElectionReset:   time.Now(),
		randElectionTimeout: time.Duration(rand.Intn(350-150+1)+150) * time.Millisecond,
	}
}

func (cm *ConsensusModule) startElection() {
	cm.state = Candidate
	cm.currentTerm += 1
	cm.votedFor = cm.id
}

func (cm *ConsensusModule) runElection(peers map[int]*ConsensusModule) {
	cm.mu.Lock()
	cm.startElection()
	cm.mu.Unlock()
	votes := 1

	majority := len(peers)/2 + 1

	for _, peer := range peers {

		if cm.id != peer.id {
			cm.mu.Lock()
			term := cm.currentTerm
			cm.mu.Unlock()

			req := VoteRequest{
				Term:        term,
				CandidateId: cm.id,
			}

			resp := peer.syncVoteRequest(req)
			fmt.Printf("Node %d received vote response from Node %d: %+v\n", cm.id, peer.id, resp)
			if resp.Term > cm.currentTerm {
				cm.mu.Lock()
				cm.currentTerm = resp.Term
				cm.state = Follower
				cm.votedFor = -1
				cm.lastElectionReset = time.Now()
				cm.mu.Unlock()
				break
			} else if resp.VoteGranted == true {
				votes++
			}

		}

	}

	if votes >= majority {
		cm.mu.Lock()
		cm.state = Leader
		cm.lastElectionReset = time.Now()
		cm.mu.Unlock()
		go cm.RunLeaderHeatbeat(peers)
	}

	fmt.Printf("Node %d completed election for term %d with %d votes, new state: %v\n", cm.id, cm.currentTerm, votes, cm.state)

}

func (cm *ConsensusModule) RunElectionTimer(peers map[int]*ConsensusModule) {
	for {
		time.Sleep(10 * time.Millisecond)

		cm.mu.Lock()

		if cm.state == Leader {
			cm.mu.Unlock()
			continue
		}

		if time.Since(cm.lastElectionReset) < cm.randElectionTimeout {
			cm.mu.Unlock()
			continue
		}

		cm.lastElectionReset = time.Now()
		cm.randElectionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond

		fmt.Printf("Node %d starting election for term %d\n", cm.id, cm.currentTerm+1)

		cm.mu.Unlock()

		go cm.runElection(peers)
	}
}

func (cm *ConsensusModule) syncVoteRequest(request VoteRequest) VoteReply {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	fmt.Printf("syncVoteRequest.............")
	if request.Term > cm.currentTerm {
		cm.currentTerm = request.Term
		cm.votedFor = -1
		cm.lastElectionReset = time.Now()
		cm.randElectionTimeout = time.Duration(rand.Intn(350-150+1)+150) * time.Millisecond
	}else{
		if request.Term < cm.currentTerm {
			fmt.Printf("Node %d received stale vote request from Node %d for term %d\n", cm.id, request.CandidateId, request.Term)
			return VoteReply{
				Term:        cm.currentTerm,
				VoteGranted: false,
		}}
	}

	var voteGranted bool
	fmt.Printf("Node %d received vote request from Node %d for term %d\n", cm.id, request.CandidateId, request.Term)
	if request.Term == cm.currentTerm && (cm.votedFor == -1 || cm.votedFor == request.CandidateId) {
		cm.votedFor = request.CandidateId
		cm.lastElectionReset = time.Now()
		cm.randElectionTimeout = time.Duration(rand.Intn(350-150+1)+150) * time.Millisecond
		voteGranted = true
		fmt.Printf("Node %d voted for Node %d in term %d\n", cm.id, request.CandidateId, request.Term)
	} else {
		fmt.Printf("Node %d rejected vote request from Node %d in term %d\n", cm.id, request.CandidateId, request.Term)
		voteGranted = false
	}

	return VoteReply{
		Term:        cm.currentTerm,
		VoteGranted: voteGranted,
	}

}

func (cm *ConsensusModule) syncFollowerWithHeartBeat(heartbeat HeartBeatReq) HeartBeatReply {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	fmt.Printf("syncFollowerWithHeartBeat.............")
	if heartbeat.Term < cm.currentTerm {
		fmt.Printf("Node %d received stale heartbeat from Node %d for term %d\n", cm.id, heartbeat.LeaderId, heartbeat.Term)
		return HeartBeatReply{
			Term:    cm.currentTerm,
			Success: false,
		}
	} else {
		if heartbeat.Term > cm.currentTerm {
			cm.votedFor = -1
			cm.currentTerm = heartbeat.Term
		}

		cm.lastElectionReset = time.Now()
		cm.state = Follower
		fmt.Printf("Node %d received heartbeat from Node %d for term %d\n", cm.id, heartbeat.LeaderId, heartbeat.Term)
		return HeartBeatReply{
			Term:    cm.currentTerm,
			Success: true,
		}

	}
}

func (cm *ConsensusModule) RunLeaderHeatbeat(peers map[int]*ConsensusModule) {
	for {
		time.Sleep(100 * time.Millisecond)

		cm.mu.Lock()
		if cm.state != Leader {
			cm.mu.Unlock()
			continue
		}
		term := cm.currentTerm
		cm.mu.Unlock()

		for _, peer := range peers {
			if peer.id == cm.id {
				continue
			}
			
			req := HeartBeatReq{
				Term:     term,
				LeaderId: cm.id,
			}

			reply := peer.syncFollowerWithHeartBeat(req)

			if reply.Term > term {
				cm.mu.Lock()
				cm.currentTerm = reply.Term
				cm.state = Follower
				cm.votedFor = -1
				cm.mu.Unlock()
				return
			}
		}
	}
}
