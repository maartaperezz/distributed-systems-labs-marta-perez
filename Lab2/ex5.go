package main

import "fmt"

// send writes a message into a send-only channel
func send(ch chan<- string) {
	ch <- "Hello from send goroutine!"
}

// receive reads a message from a receive-only channel and returns it
func receive(ch <-chan string) string {
	return <-ch
}

func main() {
	// Create an unbuffered channel to connect send and receive
	ch := make(chan string)

	// Launch send as a concurrent goroutine
	go send(ch)

	// Call receive (blocks until message arrives) and print the returned string
	message := receive(ch)
	fmt.Println("Main displayed:", message)
}
