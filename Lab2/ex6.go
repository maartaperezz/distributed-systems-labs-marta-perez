package main

import (
	"fmt"
	"math/rand"
	"time"
)

// robot simulates a runner racing in a straight line to finishLine.
// It waits for the 'start' signal, moves step by step with random delays,
// and notifies the observer through the 'finish' channel upon completion.
func robot(id int, finishLine int, start <-chan struct{}, finish chan<- string) {
	// Wait for the observer's starting signal so both start simultaneously
	<-start

	for pos := 1; pos <= finishLine; pos++ {
		// Simulate variable movement speed (50ms to 149ms per step)
		delay := time.Duration(50+rand.Intn(100)) * time.Millisecond
		time.Sleep(delay)
		fmt.Printf("Robot %d is at position %d/%d\n", id, pos, finishLine)
	}

	// Notify the observer that this robot reached the finish line
	finish <- fmt.Sprintf("Robot %d", id)
}

func main() {
	const finishLine = 10

	// Unbuffered empty-struct channel used strictly as a broadcast start signal
	start := make(chan struct{})

	// Buffered channels (capacity 1) avoids blocking the losing robot since select only reads the first finisher
	finish1 := make(chan string, 1)
	finish2 := make(chan string, 1)

	// Start both identical robot goroutines
	go robot(1, finishLine, start, finish1)
	go robot(2, finishLine, start, finish2)

	fmt.Println("Observer: Ready, set, GO!")
	// Closing the start channel unblocks both robots at the exact same time
	close(start)

	// Listen to both finish channels simultaneously using select to announce the winner
	select {
	case winner := <-finish1:
		fmt.Printf("\nObserver: %s reached the finish line first!\n", winner)
	case winner := <-finish2:
		fmt.Printf("\nObserver: %s reached the finish line first!\n", winner)
	}
}
