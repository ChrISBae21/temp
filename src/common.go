package main

import "time"

// KeyValue is a key/value pair emitted by the map function.
type KeyValue struct {
	Key   string
	Value string
}

// Task state values.
const (
	TaskIdle       = 0
	TaskInProgress = 1
	TaskCompleted  = 2
)

// Task type identifiers.
const (
	TaskMap    = "map"
	TaskReduce = "reduce"
)

// Fault-detection timing parameters.
const (
	HeartbeatInterval = 2 * time.Second
	HeartbeatTimeout  = 6 * time.Second
	TaskTimeout       = 10 * time.Second
)

// Task describes a single unit of work.
type Task struct {
	ID        int
	Type      string // TaskMap or TaskReduce
	InputFile string // map: the file to process
	ReduceID  int    // reduce: which output partition
	NReduce   int    // total reduce partitions
	NMap      int    // total map tasks
}
