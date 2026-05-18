package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

const (
	outputDir = "../output"
	logsDir   = "../logs"
	masterLog = logsDir + "/master.log"
	finalOut  = outputDir + "/mr-out-final"
)

func main() {
	// go run . [-backup a.log,b.log] <nworkers> <nreduce> <input-files...>
	backupFlag := flag.String("backup", "", "comma-separated backup log paths inside logs/ (optional)")
	flag.Usage = usage
	flag.Parse()

	args := flag.Args()
	if len(args) < 3 {
		usage()
		os.Exit(1)
	}

	nWorkers := mustAtoi(args[0])
	nReduce := mustAtoi(args[1])
	files := args[2:]

	var backups []string
	if *backupFlag != "" {
		for _, b := range strings.Split(*backupFlag, ",") {
			backups = append(backups, filepath.Join(logsDir, b))
		}
	}

	os.MkdirAll(outputDir, 0755)
	os.MkdirAll(logsDir, 0755)
	cleanup()

	m := NewMaster(files, nReduce, masterLog, backups)
	RecoverFromLog(m, masterLog) // no-op on first run; restores state after a crash
	go m.checkWorkers()

	log.Printf("Starting %d workers, %d map tasks, %d reduce tasks", nWorkers, len(files), nReduce)

	var wg sync.WaitGroup
	for i := 0; i < nWorkers; i++ {
		wg.Add(1)
		id := i
		go func() {
			defer wg.Done()
			NewWorker(id, m).run()
		}()
	}

	wg.Wait()
	merge()
	log.Printf("MapReduce complete. Word counts are in %s.", finalOut)
}

// merge reads all mr-out-* partition files, sorts by word, and writes a single
// output/mr-out-final file. The partition files are deleted afterwards.
func merge() {
	partitions, _ := filepath.Glob("mr-out-*")

	var lines []string
	for _, p := range partitions {
		f, err := os.Open(p)
		if err != nil {
			log.Printf("merge: cannot open %s: %v", p, err)
			continue
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			if t := scanner.Text(); t != "" {
				lines = append(lines, t)
			}
		}
		f.Close()
	}

	sort.Strings(lines)

	out, err := os.Create(finalOut)
	if err != nil {
		log.Printf("merge: cannot create %s: %v", finalOut, err)
		return
	}
	for _, l := range lines {
		fmt.Fprintln(out, l)
	}
	out.Close()

	for _, p := range partitions {
		os.Remove(p)
	}
}

func cleanup() {
	os.Remove(masterLog)
	os.Remove(finalOut)
	matches, _ := filepath.Glob("mr-out-*")
	for _, f := range matches {
		os.Remove(f)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `Fault-tolerant MapReduce — word frequency counter

Usage:
  go run . [-backup a.log,b.log] <nworkers> <nreduce> <input-files...>

  -backup     comma-separated backup log filenames placed in logs/ (optional)
  nworkers    number of worker goroutines to spawn
  nreduce     number of reduce partitions
  input-files one or more text files to count words in

Fault tolerance:
  Worker failure  — each worker sends heartbeats every 2s; if the master
                    sees no heartbeat for 6s it resets that worker's tasks
                    so another worker can pick them up.
  Master failure  — the master writes a write-ahead log to logs/master.log
                    and any backup logs before every state change; restarting
                    with the same arguments replays the log and resumes.

Examples:
  go run . 3 3 ../pg-being_ernest.txt ../pg-metamorphosis.txt
  go run . -backup backup.log 4 2 ../pg-being_ernest.txt ../pg-metamorphosis.txt

Output: output/mr-out-final (merged and sorted)
Logs:   logs/master.log (and logs/<backup> if -backup is set)
`)
}

func mustAtoi(s string) int {
	var n int
	if _, err := fmt.Sscan(s, &n); err != nil {
		log.Fatalf("expected integer, got %q: %v", s, err)
	}
	return n
}
