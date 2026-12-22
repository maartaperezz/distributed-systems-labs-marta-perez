package main

import (
	"fmt"
	"sync"
)

func graphNode(
	id int,
	rounds int,
	inEdges []<-chan int,
	outEdges []chan<- int,
	leaderCh chan<- int,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	maxID := id

	// Synchronous flooding rounds (at most graph diameter <= N-1)
	for r := 0; r < rounds; r++ {
		// 1. Send current maxID along all outgoing edges
		for _, out := range outEdges {
			out <- maxID
		}

		// 2. Receive from all incoming edges and compute the maximum
		for _, in := range inEdges {
			receivedID := <-in
			if receivedID > maxID {
				maxID = receivedID
			}
		}
	}

	// Termination condition: node declares itself leader iff maxID == id
	if maxID == id {
		fmt.Printf("Node %d: max_id = %d -> I am the LEADER!\n", id, maxID)
		leaderCh <- id
	} else {
		fmt.Printf("Node %d: max_id = %d -> non-leader.\n", id, maxID)
	}
}

func main() {
	// Strongly connected directed graph with 5 nodes:
	// 0 -> 1, 0 -> 2
	// 1 -> 2, 1 -> 3
	// 2 -> 4
	// 3 -> 0, 3 -> 4
	// 4 -> 1
	ids := []int{15, 8, 53, 21, 34}
	n := len(ids)

	type Edge struct{ from, to int }
	edges := []Edge{
		{0, 1}, {0, 2},
		{1, 2}, {1, 3},
		{2, 4},
		{3, 0}, {3, 4},
		{4, 1},
	}

	inEdges := make([][]<-chan int, n)
	outEdges := make([][]chan<- int, n)

	// Create a buffered channel for each directed edge
	for _, e := range edges {
		ch := make(chan int, 1)
		outEdges[e.from] = append(outEdges[e.from], ch)
		inEdges[e.to] = append(inEdges[e.to], ch)
	}

	leaderCh := make(chan int, 1)
	var wg sync.WaitGroup

	// Upper bound on graph diameter is n - 1 rounds
	rounds := n - 1

	fmt.Println("Node IDs in strongly connected graph:", ids)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go graphNode(ids[i], rounds, inEdges[i], outEdges[i], leaderCh, &wg)
	}

	wg.Wait()
	close(leaderCh)

	fmt.Println("Final Elected Leader:", <-leaderCh)
}
