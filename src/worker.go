package main

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Worker executes map and reduce tasks assigned by the master.
type Worker struct {
	id     int
	master *Master
	done   chan struct{} // closed when run() exits, stops the heartbeat goroutine
}

// NewWorker creates a worker goroutine connected to the given master.
func NewWorker(id int, master *Master) *Worker {
	return &Worker{id: id, master: master, done: make(chan struct{})}
}

// run is the main task loop. It requests tasks from the master, executes them,
// and reports results until the master signals that all work is done.
func (w *Worker) run() {
	defer close(w.done)

	// Register initial heartbeat and start the background sender.
	w.master.Heartbeat(w.id)
	go w.sendHeartbeats()

	log.Printf("Worker %d started", w.id)

	for {
		task, hasTask, allDone := w.master.RequestTask(w.id)
		if allDone {
			log.Printf("Worker %d: all tasks done, shutting down", w.id)
			return
		}
		if !hasTask {
			// No idle task right now; all are in-progress somewhere. Poll again.
			time.Sleep(500 * time.Millisecond)
			continue
		}

		var success bool
		if task.Type == TaskMap {
			success = w.doMap(task)
		} else {
			success = w.doReduce(task)
		}
		w.master.ReportTask(w.id, task.ID, task.Type, success)
	}
}

// sendHeartbeats pings the master every HeartbeatInterval until the worker exits.
func (w *Worker) sendHeartbeats() {
	for {
		select {
		case <-w.done:
			return
		case <-time.After(HeartbeatInterval):
			w.master.Heartbeat(w.id)
		}
	}
}

// doMap reads InputFile, runs the word-count map function, and partitions the
// output into NReduce intermediate files named mr-<mapID>-<reduceID>.
func (w *Worker) doMap(task Task) bool {
	data, err := os.ReadFile(task.InputFile)
	if err != nil {
		log.Printf("Worker %d: map task %d: cannot read %s: %v", w.id, task.ID, task.InputFile, err)
		return false
	}

	kvs := mapWords(task.InputFile, string(data))

	buckets := make([][]KeyValue, task.NReduce)
	for _, kv := range kvs {
		b := ihash(kv.Key) % task.NReduce
		buckets[b] = append(buckets[b], kv)
	}

	for y, bucket := range buckets {
		fname := fmt.Sprintf("mr-%d-%d", task.ID, y)
		tmp := fname + ".tmp"
		f, err := os.Create(tmp)
		if err != nil {
			log.Printf("Worker %d: map task %d: cannot create %s: %v", w.id, task.ID, fname, err)
			return false
		}
		enc := json.NewEncoder(f)
		for _, kv := range bucket {
			if err := enc.Encode(kv); err != nil {
				f.Close()
				os.Remove(tmp)
				return false
			}
		}
		f.Close()
		if err := os.Rename(tmp, fname); err != nil {
			return false
		}
	}

	log.Printf("Worker %d: map task %d complete (%s → %d partitions, %d pairs)",
		w.id, task.ID, task.InputFile, task.NReduce, len(kvs))
	return true
}

// doReduce reads all intermediate files for partition ReduceID, sorts by key,
// runs the reduce function, and writes the result to mr-out-<reduceID>.
func (w *Worker) doReduce(task Task) bool {
	var intermediate []KeyValue
	for mapID := 0; mapID < task.NMap; mapID++ {
		fname := fmt.Sprintf("mr-%d-%d", mapID, task.ReduceID)
		f, err := os.Open(fname)
		if err != nil {
			// Fine — that map task may have emitted nothing for this partition.
			continue
		}
		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		f.Close()
	}

	sort.Slice(intermediate, func(i, j int) bool {
		return intermediate[i].Key < intermediate[j].Key
	})

	oname := fmt.Sprintf("mr-out-%d", task.ReduceID)
	tmp := oname + ".tmp"
	ofile, err := os.Create(tmp)
	if err != nil {
		log.Printf("Worker %d: reduce task %d: cannot create output: %v", w.id, task.ID, err)
		return false
	}

	for i := 0; i < len(intermediate); {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		vals := make([]string, j-i)
		for k := i; k < j; k++ {
			vals[k-i] = intermediate[k].Value
		}
		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, countWords(vals))
		i = j
	}
	ofile.Close()
	if err := os.Rename(tmp, oname); err != nil {
		return false
	}

	// Delete intermediate files now that output is committed.
	for mapID := 0; mapID < task.NMap; mapID++ {
		os.Remove(fmt.Sprintf("mr-%d-%d", mapID, task.ReduceID))
	}

	log.Printf("Worker %d: reduce task %d complete (partition %d → %s)",
		w.id, task.ID, task.ReduceID, oname)
	return true
}

// ---- Word-count map/reduce functions ----

// mapWords splits file contents into (word, "1") key/value pairs.
func mapWords(_ string, contents string) []KeyValue {
	isDelim := func(r rune) bool { return !unicode.IsLetter(r) }
	words := strings.FieldsFunc(contents, isDelim)
	kvs := make([]KeyValue, len(words))
	for i, w := range words {
		kvs[i] = KeyValue{w, "1"}
	}
	return kvs
}

// countWords returns the number of occurrences as a string.
func countWords(values []string) string {
	return strconv.Itoa(len(values))
}

// ihash returns a stable non-negative hash for a key used to assign partitions.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}
