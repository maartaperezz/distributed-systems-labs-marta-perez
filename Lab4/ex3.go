package main

import (
	"fmt"
	"math"
	"sync"
)

func main() {
	// 5 nodes in a bidirectional ring (undirected regular graph, degree d = 2 for all nodes)
	// Because it is regular and symmetric, the weight matrix A is doubly stochastic,
	// guaranteeing convergence to the exact arithmetic mean of initial votes.
	initialVotes := []float64{1.0, 0.0, 1.0, 1.0, 0.0} // 3 votes for 1 (YES), 2 votes for 0 (NO)
	n := len(initialVotes)

	// Bidirectional ring adjacency list: each node i has 2 neighbors: (i-1+n)%n and (i+1)%n
	neighbors := make([][]int, n)
	for i := 0; i < n; i++ {
		left := (i - 1 + n) % n
		right := (i + 1) % n
		neighbors[i] = []int{left, right}
	}

	// Channels for synchronous message passing between neighbors
	// ch[from][to] carries the state value sent from node 'from' to node 'to'
	channels := make([][]chan float64, n)
	for i := 0; i < n; i++ {
		channels[i] = make([]chan float64, n)
		for _, nb := range neighbors[i] {
			channels[i][nb] = make(chan float64, 1)
		}
	}

	states := make([]float64, n)
	copy(states, initialVotes)

	const epsilon = 1e-6
	round := 0

	fmt.Println("Initial binary votes:", initialVotes)

	for {
		round++
		var wg sync.WaitGroup

		// Execute one synchronous round concurrently across all nodes
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(id int, currentVal float64) {
				defer wg.Done()

				// 1. Transmission: send current value x_i(t) to all neighbors
				for _, nb := range neighbors[id] {
					channels[id][nb] <- currentVal
				}

				// 2. Reception: receive values x_j(t) from all incoming neighbors
				sumNeighbors := 0.0
				for _, nb := range neighbors[id] {
					sumNeighbors += <-channels[nb][id]
				}

				// 3. Local update: x_i(t+1) = (1 / (d_i + 1)) * (x_i(t) + sum(x_j(t)))
				degree := float64(len(neighbors[id]))
				states[id] = (currentVal + sumNeighbors) / (degree + 1.0)
			}(i, states[i])
		}

		wg.Wait()

		// Check stopping criterion: max(states) - min(states) < epsilon
		minVal, maxVal := states[0], states[0]
		for _, v := range states {
			if v < minVal {
				minVal = v
			}
			if v > maxVal {
				maxVal = v
			}
		}

		if maxVal-minVal < epsilon {
			break
		}
	}

	consensus := states[0]
	fmt.Printf("Converged in %d rounds.\n", round)
	fmt.Printf("Final node states: [")
	for i, v := range states {
		if i > 0 {
			fmt.Print(", ")
		}
		fmt.Printf("%.6f", v)
	}
	fmt.Println("]")
	fmt.Printf("Consensus average: %.6f (true initial mean: %.6f)\n", consensus, 3.0/5.0)

	// Compare consensus average with 1/2 (0.5) to determine majority vote
	if consensus > 0.5 {
		fmt.Println("Majority Voting Result: 1 (YES - consensus > 0.5)")
	} else if consensus < 0.5 {
		fmt.Println("Majority Voting Result: 0 (NO - consensus < 0.5)")
	} else {
		fmt.Println("Majority Voting Result: TIE (consensus == 0.5)")
	}

	_ = math.Abs // keeps math import clean if needed
}
