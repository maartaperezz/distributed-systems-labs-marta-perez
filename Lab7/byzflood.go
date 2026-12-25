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

// Message represents a message transmitted between nodes in Round 1 or 2
type Message struct {
	SenderID int
	Round    int // 1 for current state, 2 for Tie value
	Value    int // 0 or 1
}

type Node struct {
	id          int
	x           int // current state x_i(t)
	s           int
	n           int // number of nodes in the system
	isByzantine bool
	inbox       chan Message
}

// Malicious broadcast in Round 1: sends a random binary value to each recipient
func (node *Node) MaliciousBcastState(nodes []*Node) {
	for _, target := range nodes {
		fakeVal := rand.Intn(2)
		target.inbox <- Message{
			SenderID: node.id,
			Round:    1,
			Value:    fakeVal,
		}
	}
}

// Honest broadcast in Round 1: sends true state x_i(t) to all nodes
func (node *Node) HonestBcastState(nodes []*Node) {
	for _, target := range nodes {
		target.inbox <- Message{
			SenderID: node.id,
			Round:    1,
			Value:    node.x,
		}
	}
}

// Malicious broadcast in Round 2 (when phase king is Byzantine):
// sends contradictory Tie values randomly chosen from {0, 1} to each recipient
func (node *Node) MaliciousBcastTie(nodes []*Node) {
	for _, target := range nodes {
		fakeTie := rand.Intn(2)
		target.inbox <- Message{
			SenderID: node.id,
			Round:    2,
			Value:    fakeTie,
		}
	}
}

// Honest broadcast in Round 2 (when phase king is correct):
// sends its computed Majority(t) value as Tie to all nodes
func (node *Node) HonestBcastTie(nodes []*Node, majority int) {
	for _, target := range nodes {
		target.inbox <- Message{
			SenderID: node.id,
			Round:    2,
			Value:    majority,
		}
	}
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)

	// Line 1: n (number of nodes) and s (maximum number of Byzantine faults)
	if !scanner.Scan() {
		fmt.Println("Error: missing first line.")
		return
	}
	firstLine := strings.Fields(scanner.Text())
	n, _ := strconv.Atoi(firstLine[0])
	s, _ := strconv.Atoi(firstLine[1])

	// Verify ByzFlood assumption: n > 4s
	if n <= 4*s {
		fmt.Printf("Error: condition n > 4s violated (n=%d, s=%d).\n", n, s)
		return
	}

	// Line 2: n binary values v_0, v_1, ..., v_{n-1}
	if !scanner.Scan() {
		fmt.Println("Error: missing initial states line.")
		return
	}
	stateFields := strings.Fields(scanner.Text())
	initialStates := make([]int, n)
	for i := 0; i < n; i++ {
		initialStates[i], _ = strconv.Atoi(stateFields[i])
	}

	// Initialize n nodes with buffered inboxes (enough capacity for Round 1 + Round 2)
	nodes := make([]*Node, n)
	for i := 0; i < n; i++ {
		nodes[i] = &Node{
			id:          i,
			x:           initialStates[i],
			s:           s,
			n:           n,
			isByzantine: false,
			inbox:       make(chan Message, n+2),
		}
	}

	// Randomly select up to s nodes to be Byzantine
	perm := rand.Perm(n)
	byzantineIDs := make([]int, 0, s)
	for i := 0; i < s; i++ {
		nodes[perm[i]].isByzantine = true
		byzantineIDs = append(byzantineIDs, perm[i])
	}

	fmt.Printf("System initialized: n=%d, s=%d | Byzantine nodes: %v\n", n, s, byzantineIDs)
	fmt.Printf("Initial states: %v\n\n", initialStates)

	// Execute s + 2 synchronous phases: t = 0, 1, ..., s + 1
	for t := 0; t <= s+1; t++ {
		var wg sync.WaitGroup
		majorities := make([]int, n)
		multiplicities := make([]int, n)

		// --- ROUND 1: Vote aggregation ---
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(u *Node) {
				defer wg.Done()
				if u.isByzantine {
					u.MaliciousBcastState(nodes)
				} else {
					u.HonestBcastState(nodes)
				}
			}(nodes[i])
		}
		wg.Wait()

		// Each node reads n Round-1 messages and computes Majority(t) and mult(t)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(u *Node) {
				defer wg.Done()
				count0, count1 := 0, 0
				for k := 0; k < n; k++ {
					msg := <-u.inbox
					if msg.Value == 1 {
						count1++
					} else {
						count0++
					}
				}

				if count1 >= n/2+1 {
					majorities[u.id] = 1
					multiplicities[u.id] = count1
				} else {
					majorities[u.id] = 0
					multiplicities[u.id] = count0
				}
			}(nodes[i])
		}
		wg.Wait()

		// --- ROUND 2: Symmetry breaking via Phase King (leader P_t where id == t) ---
		king := nodes[t]
		if king.isByzantine {
			king.MaliciousBcastTie(nodes)
		} else {
			king.HonestBcastTie(nodes, majorities[t])
		}

		// Each node reads the Tie message from P_t and updates its state x_i(t+1)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(u *Node) {
				defer wg.Done()
				tieMsg := <-u.inbox

				// Correct nodes update according to super-majority threshold (n/2 + s)
				if !u.isByzantine {
					// Using integer arithmetic: mult > n/2 + s  <=>  2*mult > n + 2*s
					if 2*multiplicities[u.id] > n+2*s {
						u.x = majorities[u.id]
					} else {
						u.x = tieMsg.Value
					}
				}
			}(nodes[i])
		}
		wg.Wait()
	}

	// Find a correct node and print the final consensus value
	consensusVal := -1
	for _, u := range nodes {
		if !u.isByzantine {
			consensusVal = u.x
			break
		}
	}

	fmt.Printf("Final consensus value of correct nodes: %d\n", consensusVal)
}
