package main

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Info represents an (id, value) pair stored in a node's memory.
type Info struct {
	ID    int
	Value int
}

// Memory is a set of tokens (union is done by insertion).
type Memory map[Info]struct{}

type Node struct {
	ID        int
	Neighbors []int
	M         Memory
	Crashed   bool
}

// Computes the diameter of a strongly connected directed graph via BFS from every node.
// Returns -1 if the graph is not strongly connected.
func diameter(adj [][]int) int {
	n := len(adj)
	diam := 0

	for src := 0; src < n; src++ {
		dist := make([]int, n)
		for i := range dist {
			dist[i] = -1
		}
		dist[src] = 0
		queue := []int{src}

		for len(queue) > 0 {
			u := queue[0]
			queue = queue[1:]

			for _, v := range adj[u] {
				if dist[v] == -1 {
					dist[v] = dist[u] + 1
					queue = append(queue, v)
				}
			}
		}

		for _, d := range dist {
			if d == -1 {
				return -1 // Node cannot be reached from src (not strongly connected)
			}
			if d > diam {
				diam = d
			}
		}
	}
	return diam
}

// Helper to clone a Memory set so concurrent goroutines do not mutate shared maps
func cloneMemory(m Memory) Memory {
	copyM := make(Memory, len(m))
	for k := range m {
		copyM[k] = struct{}{}
	}
	return copyM
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)

	// Line 1: n (number of nodes) and s (maximum number of crash faults)
	if !scanner.Scan() {
		fmt.Println("Error: missing first line.")
		return
	}
	firstFields := strings.Fields(scanner.Text())
	n, _ := strconv.Atoi(firstFields[0])
	s, _ := strconv.Atoi(firstFields[1])

	// Line 2: n token values v_0, v_1, ..., v_{n-1}
	if !scanner.Scan() {
		fmt.Println("Error: missing token values line.")
		return
	}
	tokenFields := strings.Fields(scanner.Text())
	tokens := make([]int, n)
	for i := 0; i < n; i++ {
		tokens[i], _ = strconv.Atoi(tokenFields[i])
	}

	// Next n lines: adjacency list of each node i
	adj := make([][]int, n)
	for i := 0; i < n; i++ {
		if scanner.Scan() {
			fields := strings.Fields(scanner.Text())
			for _, f := range fields {
				neighbor, err := strconv.Atoi(f)
				if err == nil {
					adj[i] = append(adj[i], neighbor)
				}
			}
		}
	}

	// Compute graph diameter
	diam := diameter(adj)
	if diam == -1 {
		fmt.Println("Error: the graph is not strongly connected.")
		return
	}

	// Initialize nodes: M_i(0) = {(i, v_i)}
	nodes := make([]*Node, n)
	for i := 0; i < n; i++ {
		mem := make(Memory)
		mem[Info{ID: i, Value: tokens[i]}] = struct{}{}
		nodes[i] = &Node{
			ID:        i,
			Neighbors: adj[i],
			M:         mem,
			Crashed:   false,
		}
	}

	// Pre-create directed channels between each node and its outgoing neighbors
	// channels[u][v] carries a Memory snapshot from u to v in each synchronous round
	channels := make([][]chan Memory, n)
	for i := 0; i < n; i++ {
		channels[i] = make([]chan Memory, n)
		for _, nb := range adj[i] {
			channels[i][nb] = make(chan Memory, 1)
		}
	}

	maxRounds := (s + 1) * diam
	crashedCount := 0
	t := 0

	// Synchronous iterations t = 0, 1, ..., (s+1)*diam
	for t <= maxRounds {
		// Randomly decide if a node crashes in this iteration (up to at most s total faults)
		// Keep at least one node alive so consensus can be observed
		if crashedCount < s && crashedCount < n-1 && rand.Intn(2) == 1 {
			// Pick a random currently healthy node to crash
			var alive []int
			for i := 0; i < n; i++ {
				if !nodes[i].Crashed {
					alive = append(alive, i)
				}
			}
			if len(alive) > 1 {
				victim := alive[rand.Intn(len(alive))]
				nodes[victim].Crashed = true
				crashedCount++
				fmt.Printf("[Round %d] Node %d suffered a CRASH fault (total crashed: %d/%d)\n",
					t, victim, crashedCount, s)
			}
		}

		// Execute one synchronous round across all nodes concurrently
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(u *Node) {
				defer wg.Done()

				// 1. Transmission: if healthy, send M_u(t) to all outgoing neighbors.
				// If crashed, send nil (representing message omission / timeout in sync round).
				var payload Memory
				if !u.Crashed {
					payload = cloneMemory(u.M)
				}
				for _, v := range u.Neighbors {
					channels[u.ID][v] <- payload
				}

				// 2. Reception & 3. Local update: M_u(t+1) = M_u(t) U U_received
				// Even if crashed, drain incoming channels so neighbors never block
				for src := 0; src < n; src++ {
					if channels[src][u.ID] != nil {
						receivedMem := <-channels[src][u.ID]
						if !u.Crashed && receivedMem != nil {
							for info := range receivedMem {
								u.M[info] = struct{}{}
							}
						}
					}
				}
			}(nodes[i])
		}

		wg.Wait()
		t++
	}

	// Pick a correct (non-crashed) node to display its final memory
	var correctNode *Node
	for _, node := range nodes {
		if !node.Crashed {
			correctNode = node
			break
		}
	}

	// Extract pairs from Memory set and sort by ID ascending
	var result []Info
	for info := range correctNode.M {
		result = append(result, info)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})

	fmt.Printf("\nGraph diameter: %d\n", diam)
	fmt.Printf("Algorithm stopped at iteration: %d (after %d rounds, (s+1)*diam = %d)\n",
		t, maxRounds+1, maxRounds)
	fmt.Printf("Final memory of correct Node %d:\n", correctNode.ID)
	for i, item := range result {
		if i > 0 {
			fmt.Print(" ")
		}
		fmt.Printf("(%d, %d)", item.ID, item.Value)
	}
	fmt.Println()
}
