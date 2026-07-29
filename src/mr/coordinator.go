package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// Task states for tracking progress
type TaskState int

const (
	StateIdle TaskState = iota
	StateInProgress
	StateCompleted
)

// TaskMeta stores state and assignment timestamp for timeout detection
type TaskMeta struct {
	state     TaskState
	startTime time.Time
}

type Coordinator struct {
	mu          sync.Mutex
	sockname    string
	mapTasks    []TaskMeta
	reduceTasks []TaskMeta
	files       []string
	NumOfMap    int
	NumOfReduce int
}

// RPC handler called by workers when a task completes
func (c *Coordinator) FinishStatus(w *WorkerInfo, resp *Response) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if w.IsMapTask {
		if w.Status && w.TaskID >= 0 && w.TaskID < len(c.mapTasks) {
			c.mapTasks[w.TaskID].state = StateCompleted
		}
	} else {
		if w.Status && w.TaskID >= 0 && w.TaskID < len(c.reduceTasks) {
			c.reduceTasks[w.TaskID].state = StateCompleted
		}
	}
	return nil
}

// RPC handler called by workers to request work
func (c *Coordinator) AskTask(args *Args, t *Task) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()

	// 1. Assign Map Tasks
	allMapsCompleted := true
	for idx := range c.mapTasks {
		if c.mapTasks[idx].state == StateCompleted {
			continue
		}

		allMapsCompleted = false

		// Check if task is Idle OR in-progress but timed out (> 10 seconds)
		isTimedOut := c.mapTasks[idx].state == StateInProgress && now.Sub(c.mapTasks[idx].startTime) > 10*time.Second

		if c.mapTasks[idx].state == StateIdle || isTimedOut {
			c.mapTasks[idx].state = StateInProgress
			c.mapTasks[idx].startTime = now

			t.TaskID = idx
			t.TaskType = "map"
			t.File = c.files[idx]
			t.NumOfMap = c.NumOfMap
			t.NumOfReduce = c.NumOfReduce
			return nil
		}
	}

	// Wait barrier: map tasks are still running, reduce tasks cannot start yet
	if !allMapsCompleted {
		t.TaskType = "wait"
		return nil
	}

	// 2. Assign Reduce Tasks (Only reached when ALL map tasks are Completed)
	allReducesCompleted := true
	for idx := range c.reduceTasks {
		if c.reduceTasks[idx].state == StateCompleted {
			continue
		}

		allReducesCompleted = false

		// Check if task is Idle OR in-progress but timed out (> 10 seconds)
		isTimedOut := c.reduceTasks[idx].state == StateInProgress && now.Sub(c.reduceTasks[idx].startTime) > 10*time.Second

		if c.reduceTasks[idx].state == StateIdle || isTimedOut {
			c.reduceTasks[idx].state = StateInProgress
			c.reduceTasks[idx].startTime = now

			t.TaskID = idx
			t.TaskType = "reduce"
			t.NumOfMap = c.NumOfMap
			t.NumOfReduce = c.NumOfReduce
			return nil
		}
	}

	if !allReducesCompleted {
		t.TaskType = "wait"
		return nil
	}

	// 3. All Map and Reduce tasks are completed
	t.TaskType = "exit"
	return nil
}

// Start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// Called periodically by main/mrcoordinator.go to check if job is finished
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, task := range c.mapTasks {
		if task.state != StateCompleted {
			return false
		}
	}

	for _, task := range c.reduceTasks {
		if task.state != StateCompleted {
			return false
		}
	}

	return true
}

// Create a Coordinator
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	c.sockname = sockname
	c.files = files
	c.NumOfMap = len(files)
	c.NumOfReduce = nReduce

	c.mapTasks = make([]TaskMeta, len(files))
	c.reduceTasks = make([]TaskMeta, nReduce)

	c.server(sockname)
	return &c
}