package main

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
)

// State represents the epidemic state of a node in the SI (Anti-entropy) model
type State int

const (
	Susceptible State = iota // S: Node has not received the update yet
	Infective                // I: Node holds the update and propagates it
)

// Message represents a Push infection message sent from an infective node to a neighbor
type Message struct {
	SenderID int
}

// RoundCmd tells a node goroutine whether it was already in state I at the start of the round
type RoundCmd struct {
	InfectedAtStart bool
}

// RoundResult reports how many Push messages a node sent during the current round
type RoundResult struct {
	NodeID         int
	MessagesSent   int
	BecameInfected bool
}

// runGossipNode simulates a single node in the network.
// In each synchronous round, only nodes already in state I at the start of the round send 1 Push.
func runGossipNode(
	id int,
	neighbors []int,
	inbox chan Message,
	allInboxes []chan Message,
	cmdCh <-chan RoundCmd,
	resCh chan<- RoundResult,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	// Wait for round commands from main() until cmdCh is closed at the end of the simulation
	for cmd := range cmdCh {
		sentCount := 0

		// Push phase: if this node was already infective at the start of round t,
		// randomly choose one neighbor and send it a Push infection message
		if cmd.InfectedAtStart && len(neighbors) > 0 {
			target := neighbors[rand.Intn(len(neighbors))]
			allInboxes[target] <- Message{SenderID: id}
			sentCount = 1
		}

		// Report completion of the Push phase to main() (acts as a round barrier)
		resCh <- RoundResult{
			NodeID:       id,
			MessagesSent: sentCount,
		}
	}
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		fmt.Println("Error: missing input header.")
		return
	}

	// Line 1: n (number of nodes), m (number of undirected edges), startNode (initially infected node s)
	header := strings.Fields(scanner.Text())
	n, _ := strconv.Atoi(header[0])
	m, _ := strconv.Atoi(header[1])
	startNode, _ := strconv.Atoi(header[2])

	// Build undirected adjacency list from the m edges
	adj := make([][]int, n)
	for i := 0; i < m && scanner.Scan(); i++ {
		edge := strings.Fields(scanner.Text())
		if len(edge) < 2 {
			continue
		}
		u, _ := strconv.Atoi(edge[0])
		v, _ := strconv.Atoi(edge[1])
		adj[u] = append(adj[u], v)
		adj[v] = append(adj[v], u)
	}

	// Initialize all nodes as Susceptible (S), except startNode which begins as Infective (I)
	states := make([]State, n)
	for i := 0; i < n; i++ {
		states[i] = Susceptible
	}
	states[startNode] = Infective

	// Buffered channels prevent blocking when multiple nodes send Push messages concurrently
	inboxes := make([]chan Message, n)
	cmdChs := make([]chan RoundCmd, n)
	resCh := make(chan RoundResult, n)
	var wg sync.WaitGroup

	// Launch one goroutine per node
	for i := 0; i < n; i++ {
		inboxes[i] = make(chan Message, n+5)
		cmdChs[i] = make(chan RoundCmd, 1)
		wg.Add(1)
		go runGossipNode(i, adj[i], inboxes[i], inboxes, cmdChs[i], resCh, &wg)
	}

	rounds := 0
	totalMessages := 0

	// Helper to count how many nodes are currently in state Infective (I)
	countInfected := func() int {
		cnt := 0
		for _, st := range states {
			if st == Infective {
				cnt++
			}
		}
		return cnt
	}

	// Execute synchronous rounds until all n nodes reach state I
	for countInfected() < n {
		rounds++

		// Snapshot who is already in state I at the start of round t.
		// Nodes infected during this round will NOT propagate until round t+1.
		for i := 0; i < n; i++ {
			cmdChs[i] <- RoundCmd{
				InfectedAtStart: states[i] == Infective,
			}
		}

		// Barrier: wait for all n goroutines to finish their Push sends and accumulate total messages
		for i := 0; i < n; i++ {
			res := <-resCh
			totalMessages += res.MessagesSent
		}

		// End-of-round reception: drain every node's inbox and transition recipients from S to I
		for i := 0; i < n; i++ {
			received := false
			for len(inboxes[i]) > 0 {
				<-inboxes[i]
				received = true
			}
			if received {
				states[i] = Infective
			}
		}
	}

	// Cleanly shut down all node goroutines by closing their command channels
	for i := 0; i < n; i++ {
		close(cmdChs[i])
	}
	wg.Wait()

	// Output format: number of rounds, followed by total Push messages transmitted
	fmt.Println(rounds)
	fmt.Println(totalMessages)
}
