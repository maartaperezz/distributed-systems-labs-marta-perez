package main

import "fmt"

func main() {
	// Create an unbuffered channel for strings
	ch := make(chan string)

	// Launch a goroutine that sends two messages sequentially on the same channel.
	// Because the channel is unbuffered, sending the first message blocks until
	// main() receives it; only then can the second message be sent.
	go func() {
		ch <- "First message"
		ch <- "Second message"
	}()

	// main() reads twice from the same channel
	// Receive both messages from the same channel in FIFO (first-in, first-out) order
	msg1 := <-ch
	msg2 := <-ch

	fmt.Println("Message 1:", msg1)
	fmt.Println("Message 2:", msg2)
}
