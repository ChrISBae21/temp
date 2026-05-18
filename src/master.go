package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

// taskState tracks a task plus its runtime assignment metadata.
type taskState struct {
	Task      Task
	State     int
	WorkerID  int
	StartTime time.Time
}

// Log entry type labels written to the write-ahead log.
const (
	logAssign   = "ASSIGN"
	logComplete = "COMPLETE"
	logFail     = "FAIL"
	logPhase    = "PHASE"
)

// logEntry is one record in the master's write-ahead log.
type logEntry struct {
	Type     string
	TaskID   int
	TaskType string
	WorkerID int
	Phase    string
	Time     time.Time
}

// Master coordinates map and reduce tasks across worker goroutines.
type Master struct {
	mu          sync.Mutex
	mapTasks    []taskState
	reduceTasks []taskState
	workerHB    map[int]time.Time // last heartbeat timestamp per worker
	phase       string            // "map" | "reduce" | "done"
	nReduce     int
	logFile     *os.File
	backupLogs  []*os.File // additional log files for replication
}

// NewMaster creates a Master for the given input files.
// backupPaths is a list of extra log files to replicate writes to.
func NewMaster(files []string, nReduce int, logPath string, backupPaths []string) *Master {
	m := &Master{
		workerHB: make(map[int]time.Time),
		nReduce:  nReduce,
		phase:    "map",
	}

	nMap := len(files)
	for i, f := range files {
		m.mapTasks = append(m.mapTasks, taskState{
			Task:  Task{ID: i, Type: TaskMap, InputFile: f, NReduce: nReduce, NMap: nMap},
			State: TaskIdle,
		})
	}
	for i := 0; i < nReduce; i++ {
		m.reduceTasks = append(m.reduceTasks, taskState{
			Task:  Task{ID: i, Type: TaskReduce, ReduceID: i, NReduce: nReduce, NMap: nMap},
			State: TaskIdle,
		})
	}

	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("master: cannot open log %s: %v", logPath, err)
	}
	m.logFile = f

	for _, bp := range backupPaths {
		bf, err := os.OpenFile(bp, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			log.Printf("master: warning: cannot open backup log %s: %v", bp, err)
			continue
		}
		m.backupLogs = append(m.backupLogs, bf)
		log.Printf("Master replicating log to %s", bp)
	}

	return m
}

// writeLog appends a log entry to the primary log and all backup logs.
// Caller must hold m.mu.
func (m *Master) writeLog(e logEntry) {
	e.Time = time.Now()
	data, _ := json.Marshal(e)
	line := string(data) + "\n"

	fmt.Fprint(m.logFile, line)
	m.logFile.Sync()

	for _, bf := range m.backupLogs {
		fmt.Fprint(bf, line)
		bf.Sync()
	}
}

// RequestTask is called by a worker goroutine to get the next available task.
// Returns (task, hasTask, allDone).
func (m *Master) RequestTask(workerID int) (Task, bool, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.phase == "done" {
		return Task{}, false, true
	}

	tasks := m.mapTasks
	if m.phase == "reduce" {
		tasks = m.reduceTasks
	}

	for i := range tasks {
		if tasks[i].State == TaskIdle {
			tasks[i].State = TaskInProgress
			tasks[i].WorkerID = workerID
			tasks[i].StartTime = time.Now()
			m.writeLog(logEntry{
				Type:     logAssign,
				TaskID:   tasks[i].Task.ID,
				TaskType: tasks[i].Task.Type,
				WorkerID: workerID,
			})
			log.Printf("Assigned %s task %d to worker %d", tasks[i].Task.Type, tasks[i].Task.ID, workerID)
			return tasks[i].Task, true, false
		}
	}
	// All tasks are in-progress; caller should retry shortly.
	return Task{}, false, false
}

// ReportTask is called by a worker goroutine to report task completion or failure.
func (m *Master) ReportTask(workerID, taskID int, taskType string, success bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var ts *taskState
	if taskType == TaskMap && taskID < len(m.mapTasks) {
		ts = &m.mapTasks[taskID]
	} else if taskType == TaskReduce && taskID < len(m.reduceTasks) {
		ts = &m.reduceTasks[taskID]
	}
	if ts == nil || ts.WorkerID != workerID || ts.State != TaskInProgress {
		// Stale report — task was already rescheduled after a timeout.
		return
	}

	if success {
		ts.State = TaskCompleted
		m.writeLog(logEntry{Type: logComplete, TaskID: taskID, TaskType: taskType, WorkerID: workerID})
		log.Printf("Worker %d completed %s task %d", workerID, taskType, taskID)
		m.tryAdvancePhase()
	} else {
		ts.State = TaskIdle
		ts.WorkerID = -1
		m.writeLog(logEntry{Type: logFail, TaskID: taskID, TaskType: taskType, WorkerID: workerID})
		log.Printf("Worker %d failed %s task %d — rescheduling", workerID, taskType, taskID)
	}
}

// Heartbeat is called by a worker goroutine to record its liveness.
func (m *Master) Heartbeat(workerID int) {
	m.mu.Lock()
	m.workerHB[workerID] = time.Now()
	m.mu.Unlock()
}

// tryAdvancePhase checks whether all tasks in the current phase are complete
// and advances to the next phase if so. Caller must hold m.mu.
func (m *Master) tryAdvancePhase() {
	if m.phase == "map" {
		for _, ts := range m.mapTasks {
			if ts.State != TaskCompleted {
				return
			}
		}
		m.phase = "reduce"
		m.writeLog(logEntry{Type: logPhase, Phase: "reduce"})
		log.Println("All map tasks complete — advancing to reduce phase")
	} else if m.phase == "reduce" {
		for _, ts := range m.reduceTasks {
			if ts.State != TaskCompleted {
				return
			}
		}
		m.phase = "done"
		m.writeLog(logEntry{Type: logPhase, Phase: "done"})
		log.Println("All reduce tasks complete — job finished")
	}
}

// checkWorkers runs in a background goroutine. It detects workers whose
// heartbeats have gone silent and reschedules their in-progress tasks.
func (m *Master) checkWorkers() {
	for {
		time.Sleep(HeartbeatInterval)
		m.mu.Lock()
		now := time.Now()
		for id, lastHB := range m.workerHB {
			if now.Sub(lastHB) > HeartbeatTimeout {
				log.Printf("Worker %d heartbeat timeout — rescheduling its tasks", id)
				m.rescheduleWorkerTasks(id)
				delete(m.workerHB, id)
			}
		}
		m.rescheduleTimedOutTasks()
		m.mu.Unlock()
	}
}

// rescheduleWorkerTasks resets every in-progress task owned by workerID back
// to idle. Caller must hold m.mu.
func (m *Master) rescheduleWorkerTasks(workerID int) {
	for i := range m.mapTasks {
		if m.mapTasks[i].WorkerID == workerID && m.mapTasks[i].State == TaskInProgress {
			m.mapTasks[i].State = TaskIdle
			m.mapTasks[i].WorkerID = -1
			log.Printf("Map task %d rescheduled (worker %d gone)", m.mapTasks[i].Task.ID, workerID)
		}
	}
	for i := range m.reduceTasks {
		if m.reduceTasks[i].WorkerID == workerID && m.reduceTasks[i].State == TaskInProgress {
			m.reduceTasks[i].State = TaskIdle
			m.reduceTasks[i].WorkerID = -1
			log.Printf("Reduce task %d rescheduled (worker %d gone)", m.reduceTasks[i].Task.ID, workerID)
		}
	}
}

// rescheduleTimedOutTasks resets any in-progress task whose wall-clock age
// exceeds TaskTimeout. Caller must hold m.mu.
func (m *Master) rescheduleTimedOutTasks() {
	now := time.Now()
	for i := range m.mapTasks {
		ts := &m.mapTasks[i]
		if ts.State == TaskInProgress && now.Sub(ts.StartTime) > TaskTimeout {
			log.Printf("Map task %d timed out — rescheduling", ts.Task.ID)
			ts.State = TaskIdle
			ts.WorkerID = -1
		}
	}
	for i := range m.reduceTasks {
		ts := &m.reduceTasks[i]
		if ts.State == TaskInProgress && now.Sub(ts.StartTime) > TaskTimeout {
			log.Printf("Reduce task %d timed out — rescheduling", ts.Task.ID)
			ts.State = TaskIdle
			ts.WorkerID = -1
		}
	}
}

// IsDone returns true once all tasks have been completed.
func (m *Master) IsDone() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.phase == "done"
}
