package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Struct representing 2D coordinates (from Lab 2 Section 1)
type Point struct {
	X int
	Y int
}

// robotWorker simulates a robot traversing a 2D path while exchanging coordinates
// with the other robot and reporting completion to the observer (main).
func robotWorker(
	id int,
	path []Point,
	start <-chan struct{},
	outCoords chan<- Point,
	inCoords <-chan Point,
	observer chan<- string,
) {
	// Wait for observer's simultaneous start signal
	<-start

	// WaitGroup to ensure this robot finishes reading all coordinates from the other
	// robot before reporting completion to the observer
	var readWg sync.WaitGroup
	readWg.Add(1)

	// Concurrently read all 2D positions sent by the other robot until it closes its channel
	go func() {
		defer readWg.Done()
		// 'range' automatically reads until 'inCoords' is closed by the sender
		for pos := range inCoords {
			fmt.Printf("Robot %d received other robot's position: (%d, %d)\n", id, pos.X, pos.Y)
		}
		fmt.Printf("Robot %d noticed the other robot has stopped.\n", id)
	}()

	// Traverse own path and periodically send 2D coordinates to the other robot
	for _, step := range path {
		time.Sleep(time.Duration(100+rand.Intn(150)) * time.Millisecond)
		fmt.Printf("Robot %d moved to (%d, %d) and sends coordinates...\n", id, step.X, step.Y)
		outCoords <- step
	}

	// Finished traversing path: close outgoing channel to notify the other robot that no more coordinates will be sent
	fmt.Printf("Robot %d finished its path and stopped.\n", id)
	close(outCoords)

	// Wait until all remaining positions from the other robot have been read
	readWg.Wait()

	// Report task completion to the observer (main)
	observer <- fmt.Sprintf("Robot %d has completely finished its task.", id)
}

func main() {
	start := make(chan struct{})

	// Buffered channels so neither robot blocks if one moves slightly faster than the other
	ch1To2 := make(chan Point, 10)
	ch2To1 := make(chan Point, 10)
	observer := make(chan string, 2)

	// Define 2D paths for both identical robots
	path1 := []Point{{0, 0}, {1, 2}, {2, 4}, {3, 6}, {4, 8}}
	path2 := []Point{{10, 10}, {9, 8}, {8, 6}, {7, 4}}

	// Notice how channels are crossed: Robot 1 writes to ch1To2 and reads from ch2To1, and vice versa
	go robotWorker(1, path1, start, ch1To2, ch2To1, observer)
	go robotWorker(2, path2, start, ch2To1, ch1To2, observer)

	fmt.Println("Observer: Starting both robots...")
	// Closing 'start' unblocks both robots simultaneously
	close(start)

	// Observer waits for both robots to report completion
	for i := 0; i < 2; i++ {
		report := <-observer
		fmt.Println("Observer received report ->", report)
	}

	fmt.Println("Observer: Simulation complete.")
}
