package mr

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"net/rpc"
	"os"
	"sort"
	"strings"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

func runMapTask(task Task, mapf func(string, string) []KeyValue) bool {
	filename := task.File
	content, err := os.ReadFile(filename)
	if err != nil {
		fmt.Printf("Failed to read file %s: %v\n", filename, err)
		return false
	}

	intermediate := make([][]KeyValue, task.NumOfReduce)
	kva := mapf(filename, string(content))
	for _, kv := range kva {
		reduceID := ihash(kv.Key) % task.NumOfReduce
		intermediate[reduceID] = append(intermediate[reduceID], kv)
	}

	for i := 0; i < task.NumOfReduce; i++ {
		finalfilename := fmt.Sprintf("mr-%d-%d", task.TaskID, i)

		tempFile, err := os.CreateTemp(".", "mr-tmp-map-*")
		if err != nil {
			fmt.Printf("Failed to create temp file: %v\n", err)
			return false
		}

		writer := bufio.NewWriter(tempFile)
		for _, kv := range intermediate[i] {
			_, err = fmt.Fprintf(writer, "%s %s\n", kv.Key, kv.Value)
			if err != nil {
				fmt.Printf("Error writing to tempFile: %v\n", err)
				tempFile.Close()
				os.Remove(tempFile.Name())
				return false
			}
		}
		writer.Flush()
		tempFile.Close()

		os.Rename(tempFile.Name(), finalfilename)
	}

	return true
}

func runReduceTask(task Task, reducef func(string, []string) string) bool {
	intermediate := make(map[string][]string)

	for i := 0; i < task.NumOfMap; i++ {
		filename := fmt.Sprintf("mr-%d-%d", i, task.TaskID)
		file, err := os.Open(filename)
		if err != nil {
			continue
		}

		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			line := scanner.Text()
			kvArr := strings.SplitN(line, " ", 2)
			if len(kvArr) == 2 {
				intermediate[kvArr[0]] = append(intermediate[kvArr[0]], kvArr[1])
			}
		}

		file.Close()
	}

	var keys []string
	for k := range intermediate {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	finalfilename := fmt.Sprintf("mr-out-%d", task.TaskID)
	tempFile, err := os.CreateTemp(".", "mr-tmp-red-*")
	if err != nil {
		fmt.Printf("Failed to create temp file: %v\n", err)
		return false
	}

	writer := bufio.NewWriter(tempFile)
	for _, key := range keys {
		output := reducef(key, intermediate[key])
		_, err = fmt.Fprintf(writer, "%s %s\n", key, output)
		if err != nil {
			fmt.Printf("Error writing to tempFile: %v\n", err)
			tempFile.Close()
			os.Remove(tempFile.Name())
			return false
		}
	}
	writer.Flush()
	tempFile.Close()

	os.Rename(tempFile.Name(), finalfilename)
	return true
}

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	coordSockName = sockname

	for {
		task := Task{}
		args := Args{}
		ok := call("Coordinator.AskTask", &args, &task)
		if ok {
			worker := WorkerInfo{}
			resp := Response{}

			if task.TaskType == "map" {
				success := runMapTask(task, mapf)
				if success {
					worker.IsMapTask = true
					worker.Status = true
					worker.TaskID = task.TaskID
					call("Coordinator.FinishStatus", &worker, &resp)
				}
			} else if task.TaskType == "reduce" {
				success := runReduceTask(task, reducef)
				if success {
					worker.IsMapTask = false
					worker.Status = true
					worker.TaskID = task.TaskID
					call("Coordinator.FinishStatus", &worker, &resp)
				}
			} else if task.TaskType == "wait" {
				time.Sleep(500 * time.Millisecond)
			} else if task.TaskType == "exit" {
				return
			}
		} else {
			// Coordinator socket is gone or unreadable; worker exits cleanly
			return
		}
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
    c, err := rpc.DialHTTP("unix", coordSockName)
    if err != nil {
        return false // Quietly signal RPC failure so Worker() can exit gracefully
    }
    defer c.Close()

    if err := c.Call(rpcname, args, reply); err == nil {
        return true
    }
    return false
}