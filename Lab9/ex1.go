package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// OpType defines the three possible document operations in Operational Transformation (OT)
type OpType string

const (
	OpIns  OpType = "INS"  // Insert a character at a given position
	OpDel  OpType = "DEL"  // Delete the character at a given position
	OpNoop OpType = "NOOP" // Null operation (used when two concurrent deletes cancel out)
)

// Operation represents an edit created by a specific client
type Operation struct {
	Type     OpType
	Pos      int
	Char     rune // Rune supports multi-byte UTF-8 characters safely
	ClientID int  // Used as a deterministic tie-breaker for concurrent insertions at the same position
}

// MsgKind identifies the internal message type exchanged between main, clients, and server
type MsgKind string

const (
	MsgLocalOp     MsgKind = "LOCAL_OP"     // New edit originating locally at a client
	MsgReadDoc     MsgKind = "READ_DOC"     // Request to read a client's current local replica
	MsgFlushBuffer MsgKind = "FLUSH_BUFFER" // Triggers SYNC: send unsent buffered ops to server
	MsgServerBcast MsgKind = "SERVER_BCAST" // Server broadcasts an applied op to other clients
)

// Message is the envelope sent over Go channels between goroutines
type Message struct {
	Kind    MsgKind
	Op      Operation
	ReplyCh chan string   // Used by READ to return the document string
	DoneCh  chan struct{} // Closed when processing completes to enforce sequential execution
}

// IT (Inclusion Transformation) adjusts operation o1 assuming concurrent operation o2
// has already been applied, preserving both convergence and user intention.
func IT(o1, o2 Operation) Operation {
	// If either operation is a no-op, no position adjustment is needed
	if o1.Type == OpNoop || o2.Type == OpNoop {
		return o1
	}

	res := o1

	switch o1.Type {
	case OpIns:
		if o2.Type == OpIns {
			// INS vs INS: shift right if o2 inserted before o1.
			// Tie-breaking rule: if both insert at the exact same position, the smaller ClientID goes first.
			if o2.Pos < o1.Pos || (o2.Pos == o1.Pos && o2.ClientID < o1.ClientID) {
				res.Pos = o1.Pos + 1
			}
		} else if o2.Type == OpDel {
			// INS vs DEL: shift left if o2 deleted a character strictly before o1's insertion point
			if o2.Pos < o1.Pos {
				res.Pos = o1.Pos - 1
			}
		}

	case OpDel:
		if o2.Type == OpIns {
			// DEL vs INS: shift right if o2 inserted at or before the character o1 intends to delete
			if o2.Pos <= o1.Pos {
				res.Pos = o1.Pos + 1
			}
		} else if o2.Type == OpDel {
			if o2.Pos < o1.Pos {
				// DEL vs DEL: shift left if o2 deleted a character strictly before o1
				res.Pos = o1.Pos - 1
			} else if o2.Pos == o1.Pos {
				// Both clients deleted the exact same character -> o1 becomes a no-op
				res.Type = OpNoop
			}
		}
	}

	return res
}

// applyOperation applies an INS or DEL operation to a UTF-8 document stored as a slice of runes.
// Using []rune ensures positions index actual Unicode characters rather than raw bytes.
func applyOperation(doc []rune, op Operation) []rune {
	switch op.Type {
	case OpIns:
		// Clamp position to valid document bounds [0, len(doc)]
		if op.Pos < 0 {
			op.Pos = 0
		}
		if op.Pos > len(doc) {
			op.Pos = len(doc)
		}
		newDoc := make([]rune, 0, len(doc)+1)
		newDoc = append(newDoc, doc[:op.Pos]...)
		newDoc = append(newDoc, op.Char)
		newDoc = append(newDoc, doc[op.Pos:]...)
		return newDoc

	case OpDel:
		// Delete character only if position is within valid bounds [0, len(doc)-1]
		if op.Pos >= 0 && op.Pos < len(doc) {
			newDoc := make([]rune, 0, len(doc)-1)
			newDoc = append(newDoc, doc[:op.Pos]...)
			newDoc = append(newDoc, doc[op.Pos+1:]...)
			return newDoc
		}
	}
	return doc
}

// runServer manages the central authoritative document.
// Because clients synchronize sequentially without network delays in this simulation,
// incoming operations always match the server's current state and require no transformation here.
func runServer(n int, serverInbox <-chan Message, clientInboxes []chan Message, wg *sync.WaitGroup) {
	defer wg.Done()

	var serverDoc []rune

	for msg := range serverInbox {
		op := msg.Op
		// Apply operation to the central server document
		serverDoc = applyOperation(serverDoc, op)

		// Broadcast the operation to every other client (excluding the sender) and wait for ACKs
		for clientID := 0; clientID < n; clientID++ {
			if clientID == op.ClientID {
				continue
			}
			ackCh := make(chan struct{})
			clientInboxes[clientID] <- Message{
				Kind:   MsgServerBcast,
				Op:     op,
				DoneCh: ackCh,
			}
			<-ackCh
		}

		// Notify the synchronizing client that the operation has been applied and broadcast
		close(msg.DoneCh)
	}
}

// runClient simulates a collaborative editor replica with optimistic local execution and an unsent buffer.
func runClient(id int, inbox <-chan Message, serverInbox chan<- Message, wg *sync.WaitGroup) {
	defer wg.Done()

	var localDoc []rune
	var buffer []Operation // Local operations not yet sent to the server

	for msg := range inbox {
		switch msg.Kind {
		case MsgLocalOp:
			// Step 1 (Local operation): apply immediately to local replica and store in unsent buffer
			localDoc = applyOperation(localDoc, msg.Op)
			buffer = append(buffer, msg.Op)
			close(msg.DoneCh)

		case MsgReadDoc:
			// Return the current local replica state as a UTF-8 string
			msg.ReplyCh <- string(localDoc)

		case MsgFlushBuffer:
			// Step 2 (Send / SYNC): send buffered operations to the server in FIFO order, then clear buffer
			for _, op := range buffer {
				doneCh := make(chan struct{})
				serverInbox <- Message{
					Op:     op,
					DoneCh: doneCh,
				}
				<-doneCh
			}
			buffer = nil
			close(msg.DoneCh)

		case MsgServerBcast:
			// Step 3 (Receive remote op S): transform S against all pending local ops in buffer
			// and simultaneously transform each buffered op against S so both sides stay consistent.
			s := msg.Op
			newBuffer := make([]Operation, 0, len(buffer))

			for _, l := range buffer {
				// Adapt buffered op L to account for S (which the server has already applied)
				lPrime := IT(l, s)
				// Adapt remote op S to account for L (which is already applied to localDoc)
				s = IT(s, l)
				newBuffer = append(newBuffer, lPrime)
			}

			buffer = newBuffer
			localDoc = applyOperation(localDoc, s)
			close(msg.DoneCh)
		}
	}
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		fmt.Println("Error: missing input header.")
		return
	}

	// Line 1: n (number of clients) and m (number of commands)
	header := strings.Fields(scanner.Text())
	n, _ := strconv.Atoi(header[0])
	m, _ := strconv.Atoi(header[1])

	// Buffered inboxes prevent deadlocks during concurrent message exchange
	serverInbox := make(chan Message, m+n)
	clientInboxes := make([]chan Message, n)
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		clientInboxes[i] = make(chan Message, m+n)
	}

	// Launch central server goroutine
	wg.Add(1)
	go runServer(n, serverInbox, clientInboxes, &wg)

	// Launch all n client goroutines
	for i := 0; i < n; i++ {
		wg.Add(1)
		go runClient(i, clientInboxes[i], serverInbox, &wg)
	}

	// Process the m input commands sequentially
	for step := 0; step < m && scanner.Scan(); step++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		cmd := fields[0]

		switch cmd {
		case "INS":
			// Format: INS id pos char
			clientID, _ := strconv.Atoi(fields[1])
			pos, _ := strconv.Atoi(fields[2])
			runes := []rune(fields[3])
			doneCh := make(chan struct{})

			clientInboxes[clientID] <- Message{
				Kind: MsgLocalOp,
				Op: Operation{
					Type:     OpIns,
					Pos:      pos,
					Char:     runes[0],
					ClientID: clientID,
				},
				DoneCh: doneCh,
			}
			<-doneCh

		case "DEL":
			// Format: DEL id pos
			clientID, _ := strconv.Atoi(fields[1])
			pos, _ := strconv.Atoi(fields[2])
			doneCh := make(chan struct{})

			clientInboxes[clientID] <- Message{
				Kind: MsgLocalOp,
				Op: Operation{
					Type:     OpDel,
					Pos:      pos,
					ClientID: clientID,
				},
				DoneCh: doneCh,
			}
			<-doneCh

		case "READ":
			// Format: READ id -> print client's local replica enclosed in double quotes
			clientID, _ := strconv.Atoi(fields[1])
			replyCh := make(chan string, 1)

			clientInboxes[clientID] <- Message{
				Kind:    MsgReadDoc,
				ReplyCh: replyCh,
			}
			docStr := <-replyCh
			fmt.Printf("\"%s\"\n", docStr)

		case "SYNC":
			// Synchronize clients sequentially in order 0, 1, ..., n-1
			for clientID := 0; clientID < n; clientID++ {
				doneCh := make(chan struct{})
				clientInboxes[clientID] <- Message{
					Kind:   MsgFlushBuffer,
					DoneCh: doneCh,
				}
				<-doneCh
			}
		}
	}

	// Clean shutdown: close all inbox channels so goroutines exit their range loops
	for i := 0; i < n; i++ {
		close(clientInboxes[i])
	}
	close(serverInbox)
	wg.Wait()
}
