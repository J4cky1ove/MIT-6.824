package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type WorkerInfo struct {
	Sockname string
	IsMapTask bool
	Status bool
	TaskID int
}

type Task struct {
	TaskID int
	File string  // used for map task
	TaskType string // "map" or "reduce" task
	NumOfMap int
	NumOfReduce int
}

type Args struct {

}

type Response struct {

}
// Add your RPC definitions here.

