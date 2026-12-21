package main

import "fmt"

func main() {
	// Create an unbuffered channel to transfer strings between goroutines
	ch := make(chan string)

	// Launch an anonymous goroutine that sends a message into the channel
	go func() { // hilo ligero, poca ram, ejecución en segundo plano
		ch <- "salut"
	}()

	// Receiving from an unbuffered channel blocks main() until the sender writes to it,
	// so no WaitGroup or Sleep is needed here for synchronization
	msg := <-ch
	fmt.Println("Received in main:", msg)
}
