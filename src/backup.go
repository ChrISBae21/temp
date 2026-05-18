package main

import (
	"bufio"
	"encoding/json"
	"log"
	"os"
)

// RecoverFromLog replays the write-ahead log at logPath into m, rebuilding
// task and phase state. Any task that was still in-progress when the process
// crashed is reset to idle so it gets reassigned on restart.
func RecoverFromLog(m *Master, logPath string) {
	f, err := os.Open(logPath)
	if err != nil {
		return // no existing log — fresh start
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	count := 0
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue
		}
		var e logEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			log.Printf("recover: skipping malformed log entry: %v", err)
			continue
		}
		applyLogEntry(m, e)
		count++
	}

	// Workers are gone after a restart; reset any orphaned in-progress tasks.
	for i := range m.mapTasks {
		if m.mapTasks[i].State == TaskInProgress {
			m.mapTasks[i].State = TaskIdle
			m.mapTasks[i].WorkerID = -1
		}
	}
	for i := range m.reduceTasks {
		if m.reduceTasks[i].State == TaskInProgress {
			m.reduceTasks[i].State = TaskIdle
			m.reduceTasks[i].WorkerID = -1
		}
	}

	log.Printf("Recovered %d log entries; resuming from phase=%q", count, m.phase)
}

// applyLogEntry updates master state according to one replayed log entry.
func applyLogEntry(m *Master, e logEntry) {
	if e.Type == logPhase {
		m.phase = e.Phase
		return
	}

	var tasks *[]taskState
	switch e.TaskType {
	case TaskMap:
		tasks = &m.mapTasks
	case TaskReduce:
		tasks = &m.reduceTasks
	default:
		return
	}

	if e.TaskID < 0 || e.TaskID >= len(*tasks) {
		return
	}

	switch e.Type {
	case logAssign:
		(*tasks)[e.TaskID].State = TaskInProgress
		(*tasks)[e.TaskID].WorkerID = e.WorkerID
	case logComplete:
		(*tasks)[e.TaskID].State = TaskCompleted
	case logFail:
		(*tasks)[e.TaskID].State = TaskIdle
		(*tasks)[e.TaskID].WorkerID = -1
	}
}
