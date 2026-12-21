package main

import (
	"fmt"
	"time"
)

// worker receives a send-only channel (chan<- bool) to send notifications of finalization
func worker(done chan<- bool) {
	fmt.Println("Worker: processing started...")
	time.Sleep(1 * time.Second) // Simulate some processing work
	fmt.Println("Worker: processing finished!")

	// Notify main() that the task is complete
	done <- true
}

func main() {
	// Unbuffered channel used solely as a completion notification signal
	done := make(chan bool)

	go worker(done)

	// Block main() until the worker sends a value through the 'done' channel.
	// The received value is discarded because we only care about the synchronization event.
	<-done
	fmt.Println("Main: received completion notification, exiting.")
}
