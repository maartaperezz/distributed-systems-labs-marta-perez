package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// LocalMsgType identifies each step of the Local-Write protocol
type LocalMsgType string

const (
	LWRead          LocalMsgType = "R1"          // Client requests a read from its local replica
	LWReadReply     LocalMsgType = "R2"          // Local replica replies immediately with its local value
	LWWrite         LocalMsgType = "W1"          // Client sends a write request to a node
	LWTransferReq   LocalMsgType = "W2_REQ"      // New primary requests ownership and current state from old primary
	LWTransferData  LocalMsgType = "W2_DATA"     // Old primary sends current value to the new primary
	LWWriteAck      LocalMsgType = "W3"          // New/current primary confirms write locally without updating backups
	LWSyncTrigger   LocalMsgType = "SYNC"        // Triggers propagation of primary's latest state to all backups
	LWBackupUpdate  LocalMsgType = "W4"          // Primary tells backup replicas to update their copy
	LWBackupAck     LocalMsgType = "W5"          // Backup acknowledges the update to the primary
	LWUpdatePrimary LocalMsgType = "NEW_PRIMARY" // Broadcasts who the new primary node is
)

// LocalMessage represents a message exchanged between clients, primary, and backup nodes
type LocalMessage struct {
	Type      LocalMsgType
	SenderID  int
	PrimaryID int
	Value     int
	ReplyCh   chan LocalMessage // Dedicated channel for direct synchronous replies/ACKs
}

// runLocalWriteNode simulates a node in the Local-Write protocol where the primary role
// migrates to whichever node executes a write.
func runLocalWriteNode(id int, n int, inbox <-chan LocalMessage, allInboxes []chan LocalMessage, wg *sync.WaitGroup) {
	defer wg.Done()

	localValue := 0
	primaryID := 0 // Initially, node 0 holds the primary replica status

	// Process incoming messages until the inbox channel is closed during shutdown
	for msg := range inbox {
		switch msg.Type {

		case LWRead:
			// R1 -> R2: Read directly from local replica (may return a stale value before SYNC)
			msg.ReplyCh <- LocalMessage{
				Type:     LWReadReply,
				SenderID: id,
				Value:    localValue,
			}

		case LWWrite:
			// W2: If this node is not the current primary, transfer object x and the primary role
			if primaryID != id {
				transferCh := make(chan LocalMessage, 1)
				allInboxes[primaryID] <- LocalMessage{
					Type:     LWTransferReq,
					SenderID: id,
					ReplyCh:  transferCh,
				}
				transferData := <-transferCh
				localValue = transferData.Value

				// Notify every other node in the system about the new primary ID
				primaryID = id
				for peer := 0; peer < n; peer++ {
					if peer != id {
						ackCh := make(chan LocalMessage, 1)
						allInboxes[peer] <- LocalMessage{
							Type:      LWUpdatePrimary,
							PrimaryID: id,
							ReplyCh:   ackCh,
						}
						<-ackCh
					}
				}
			}

			// W3: New/current primary updates its local copy and confirms immediately to the client
			// without propagating to backups yet (backups stay temporarily outdated until SYNC)
			localValue = msg.Value
			msg.ReplyCh <- LocalMessage{
				Type:     LWWriteAck,
				SenderID: id,
				Value:    localValue,
			}

		case LWTransferReq:
			// Old primary sends its current object value to the requesting new primary
			msg.ReplyCh <- LocalMessage{
				Type:     LWTransferData,
				SenderID: id,
				Value:    localValue,
			}

		case LWUpdatePrimary:
			// Update local knowledge of which node currently holds the primary role
			primaryID = msg.PrimaryID
			msg.ReplyCh <- LocalMessage{SenderID: id}

		case LWSyncTrigger:
			// SYNC (W4 -> W5): Current primary propagates its latest value to all backup replicas
			if primaryID == id {
				ackCh := make(chan LocalMessage, n-1)
				for peer := 0; peer < n; peer++ {
					if peer != id {
						allInboxes[peer] <- LocalMessage{
							Type:     LWBackupUpdate,
							SenderID: id,
							Value:    localValue,
							ReplyCh:  ackCh,
						}
					}
				}
				// Wait for ACKs from all n-1 backup replicas so all copies converge
				for i := 0; i < n-1; i++ {
					<-ackCh
				}
			}
			msg.ReplyCh <- LocalMessage{SenderID: id}

		case LWBackupUpdate:
			// W4 -> W5: Backup applies the synchronized value locally and acknowledges
			localValue = msg.Value
			msg.ReplyCh <- LocalMessage{
				Type:     LWBackupAck,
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

	// Line 1: n (number of nodes) and m (number of commands)
	header := strings.Fields(scanner.Text())
	n, _ := strconv.Atoi(header[0])
	m, _ := strconv.Atoi(header[1])

	// Create one buffered inbox channel per node to prevent send blocking
	inboxes := make([]chan LocalMessage, n)
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		inboxes[i] = make(chan LocalMessage, m+n)
	}

	// Start all n node goroutines
	for i := 0; i < n; i++ {
		wg.Add(1)
		go runLocalWriteNode(i, n, inboxes[i], inboxes, &wg)
	}

	// Tracks the current primary node so SYNC commands are sent directly to it
	currentPrimary := 0

	// Sequentially process each command (R id | W id val | SYNC)
	for op := 0; op < m && scanner.Scan(); op++ {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}

		cmd := fields[0]
		replyCh := make(chan LocalMessage, 1)

		switch cmd {
		case "R":
			// R1 -> R2: Request local read from nodeID and print its current replica value
			nodeID, _ := strconv.Atoi(fields[1])
			inboxes[nodeID] <- LocalMessage{
				Type:    LWRead,
				ReplyCh: replyCh,
			}
			res := <-replyCh
			fmt.Println(res.Value)

		case "W":
			// W1 -> W3: Send write to nodeID (triggers primary transfer if needed) and update tracker
			nodeID, _ := strconv.Atoi(fields[1])
			val, _ := strconv.Atoi(fields[2])
			inboxes[nodeID] <- LocalMessage{
				Type:    LWWrite,
				Value:   val,
				ReplyCh: replyCh,
			}
			<-replyCh
			currentPrimary = nodeID

		case "SYNC":
			// Trigger propagation from the current primary to all backup replicas
			inboxes[currentPrimary] <- LocalMessage{
				Type:    LWSyncTrigger,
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
