package main

import (
	"fmt"
	"sync"
)

func main() {
	// Create an unbuffered channel to transfer strings from main() to the goroutine
	ch := make(chan string)

	// WaitGroup ensures main() does not exit before the goroutine finishes printing
	var wg sync.WaitGroup

	// Register 1 goroutine to wait for before launching it
	wg.Add(1)
	go func() {
		// defer guarantees wg.Done() runs (-1) when the goroutine finishes, even if an error occurs
		defer wg.Done()

		// Block here until main() sends a message into the channel
		msg := <-ch
		fmt.Println("Received in goroutine:", msg)
	}() // "()" These final parentheses to run the anonymous function immediately.

	// main() sends the message into the channel (blocks until the goroutine is ready to receive)
	ch <- "salut"

	// Wait for the goroutine to finish printing before exiting main()
	wg.Wait()
}
