package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// MsgType identifies the step of the Remote-Write protocol
type MsgType string

const (
	MsgClientRead    MsgType = "R1" // Client requests a read from its local replica
	MsgReadReply     MsgType = "R2" // Local replica replies with its current value
	MsgClientWrite   MsgType = "W1" // Client sends a write request to a node
	MsgForwardWrite  MsgType = "W2" // Backup forwards the write request to the primary (node 0)
	MsgBackupUpdate  MsgType = "W3" // Primary tells all backup replicas to update their copy
	MsgBackupAck     MsgType = "W4" // Backup acknowledges the update to the primary
	MsgWriteComplete MsgType = "W5" // Primary confirms completion to the initiating node/client
)

// Message represents a message exchanged between clients, primary, and backup nodes
type Message struct {
	Type     MsgType
	SenderID int
	Value    int
	ReplyCh  chan Message // Dedicated channel for direct synchronous replies/ACKs
}

// runRemoteWriteNode simulates a single replica in the Remote-Write protocol.
// Node 0 acts as the fixed primary server; nodes 1..n-1 act as backup replicas.
func runRemoteWriteNode(id int, n int, inbox <-chan Message, allInboxes []chan Message, wg *sync.WaitGroup) {
	defer wg.Done()

	// Local replica of the shared integer variable (initialized to 0)
	localValue := 0

	// Process incoming messages until the inbox channel is closed during shutdown
	for msg := range inbox {
		switch msg.Type {

		case MsgClientRead:
			// R1 -> R2: Reads are served immediately from the node's local copy
			msg.ReplyCh <- Message{
				Type:     MsgReadReply,
				SenderID: id,
				Value:    localValue,
			}

		case MsgClientWrite:
			if id == 0 {
				// Primary (node 0) received the write directly: update local replica first
				localValue = msg.Value

				// W3: Broadcast update to all backup replicas (nodes 1..n-1)
				ackCh := make(chan Message, n-1)
				for backupID := 1; backupID < n; backupID++ {
					allInboxes[backupID] <- Message{
						Type:     MsgBackupUpdate,
						SenderID: 0,
						Value:    localValue,
						ReplyCh:  ackCh,
					}
				}

				// W4: Blocking variant -> wait for ACK from every backup replica
				for i := 0; i < n-1; i++ {
					<-ackCh
				}

				// W5: Confirm write completion back to the client
				msg.ReplyCh <- Message{
					Type:     MsgWriteComplete,
					SenderID: 0,
					Value:    localValue,
				}
			} else {
				// W2: Non-primary node forwards the write request to the primary (node 0).
				// Launched in a goroutine so this backup's main loop does NOT block waiting
				// for W5; otherwise it could not process the incoming W3 update (deadlock!).
				go func(replyTarget chan Message, val int) {
					forwardReply := make(chan Message, 1)
					allInboxes[0] <- Message{
						Type:     MsgForwardWrite,
						SenderID: id,
						Value:    val,
						ReplyCh:  forwardReply,
					}
					// Wait for W5 from primary and relay it to the client
					res := <-forwardReply
					replyTarget <- res
				}(msg.ReplyCh, msg.Value)
			}

		case MsgForwardWrite:
			// Primary handles a write forwarded by a backup node
			localValue = msg.Value

			// W3: Propagate the new value to all backup replicas
			ackCh := make(chan Message, n-1)
			for backupID := 1; backupID < n; backupID++ {
				allInboxes[backupID] <- Message{
					Type:     MsgBackupUpdate,
					SenderID: 0,
					Value:    localValue,
					ReplyCh:  ackCh,
				}
			}

			// W4: Wait until all n-1 backups acknowledge the update
			for i := 0; i < n-1; i++ {
				<-ackCh
			}

			// W5: Send completion confirmation back to the forwarding backup
			msg.ReplyCh <- Message{
				Type:     MsgWriteComplete,
				SenderID: 0,
				Value:    localValue,
			}

		case MsgBackupUpdate:
			// W3 -> W4: Backup applies the update locally and sends ACK back to primary
			localValue = msg.Value
			msg.ReplyCh <- Message{
				Type:     MsgBackupAck,
				SenderID: id,
			}
		}
	}
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		fmt.Println("Error: missing input header.")
		return
	}

	// Line 1: n (number of nodes) and m (number of client operations)
	header := strings.Fields(scanner.Text())
	n, _ := strconv.Atoi(header[0])
	m, _ := strconv.Atoi(header[1])

	// Create one buffered inbox channel per node to prevent send blocking
	inboxes := make([]chan Message, n)
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		inboxes[i] = make(chan Message, m+n)
	}

	// Start all n node goroutines
	for i := 0; i < n; i++ {
		wg.Add(1)
		go runRemoteWriteNode(i, n, inboxes[i], inboxes, &wg)
	}

	// Sequentially process each client operation (R id | W id val)
	for op := 0; op < m && scanner.Scan(); op++ {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}

		cmd := fields[0]
		nodeID, _ := strconv.Atoi(fields[1])
		replyCh := make(chan Message, 1)

		if cmd == "R" {
			// R1: Send read request to nodeID and wait for R2
			inboxes[nodeID] <- Message{
				Type:    MsgClientRead,
				ReplyCh: replyCh,
			}
			reply := <-replyCh
			fmt.Println(reply.Value)
		} else if cmd == "W" {
			// W1: Send write request to nodeID and block until W5 confirms all backups updated
			val, _ := strconv.Atoi(fields[2])
			inboxes[nodeID] <- Message{
				Type:    MsgClientWrite,
				Value:   val,
				ReplyCh: replyCh,
			}
			<-replyCh
		}
	}

	// Close all node inboxes so their range loops exit cleanly, then wait for all goroutines
	for i := 0; i < n; i++ {
		close(inboxes[i])
	}
	wg.Wait()
}
