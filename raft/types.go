package raft

type State int

const (	
	Follower State = iota
	Candidate
	Leader
)

type Term int64

type ElectionTimer struct {
	TimeoutMin int
	TimeoutMax int
}