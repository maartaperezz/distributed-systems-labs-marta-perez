package main

import (
	"fmt"
	"sync"
)

type Msg struct {
	Value int
	Done  bool // the leader announces that it has been elected
}

// Performs the node's internal operations in a unidirectional ring
func node(id int, in <-chan Msg, out chan<- Msg, isLeader *bool, wg *sync.WaitGroup) {
	defer wg.Done()

	// Step 1: Every node initially sends its own ID to the next neighbor
	out <- Msg{Value: id, Done: false}

	// Step 2: Listen for incoming messages until termination announcement completes the loop
	for msg := range in {
		if msg.Done {
			// If this node is NOT the leader, forward the Done announcement and terminate
			if !*isLeader {
				out <- msg
			}
			// If this node IS the leader, the Done message has completed the full ring
			return
		}

		if msg.Value > id {
			// Forward larger IDs around the ring
			out <- msg
		} else if msg.Value == id {
			// My own ID returned unchanged -> I am the maximum ID (leader)
			*isLeader = true
			out <- Msg{Value: id, Done: true}
		}
		// If msg.Value < id, drop the message (do not forward)
	}
}

// Initializes the unidirectional ring and returns the leader's ID
func RingFlooding(ids []int) int {
	n := len(ids)
	if n == 0 {
		return -1
	}

	// Create n buffered channels (capacity n prevents blocking when multiple messages circulate)
	channels := make([]chan Msg, n)
	for i := 0; i < n; i++ {
		channels[i] = make(chan Msg, n)
	}

	isLeader := make([]bool, n)
	var wg sync.WaitGroup

	// Connect node i to node (i+1)%n forming a unidirectional ring
	// The last node (n-1) connects back to the first node (0)
	for i := 0; i < n; i++ {
		wg.Add(1)
		inCh := channels[i]
		outCh := channels[(i+1)%n]
		go node(ids[i], inCh, outCh, &isLeader[i], &wg)
	}

	wg.Wait()

	// Find and return the ID of the node marked as leader
	for i := 0; i < n; i++ {
		if isLeader[i] {
			return ids[i]
		}
	}
	return -1
}

func main() {
	ids := []int{14, 3, 42, 7, 29, 18}
	fmt.Println("Ring node IDs:", ids)

	leaderID := RingFlooding(ids)
	fmt.Println("Elected Leader ID:", leaderID)
}
