package main

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"
)

type LamportClock struct {
	counter int
}

// Pointer receiver (*LamportClock) is required so the actual clock counter is modified in memory (not a copy).
// Increments the counter for an internal event
func (l *LamportClock) Tick() {
	l.counter++
}

// Increments the counter before sending a message
func (l *LamportClock) Send() {
	l.counter++
}

// Updates counter to max(local, ts) + 1 upon receiving a message
func (l *LamportClock) Receive(ts int) {
	if ts > l.counter {
		l.counter = ts
	}
	l.counter++
}

type Message struct {
	sender int
	ts     int
}

type Event struct {
	process          int
	internal_counter int
	kind             string // "internal", "send", "recu"
}

// Returns true if event a precedes event b in Lamport total order
func less(a, b Event) bool {
	if a.internal_counter != b.internal_counter {
		return a.internal_counter < b.internal_counter
	}
	// Tie-breaker using process ID when logical timestamps are equal
	return a.process < b.process
}

func processNode(
	id int,
	inCh <-chan Message,
	outCh chan<- Message,
	eventsCh chan<- Event,
	wg *sync.WaitGroup,
) {
	defer wg.Done()
	clock := &LamportClock{counter: 0}

	// Helper to simulate random internal ticks/events between communication operations
	randomInternalTicks := func() {
		ticks := 1 + rand.Intn(2) // 1 or 2 random internal events
		for i := 0; i < ticks; i++ {
			time.Sleep(time.Duration(10+rand.Intn(30)) * time.Millisecond)
			clock.Tick()
			eventsCh <- Event{
				process:          id,
				internal_counter: clock.counter,
				kind:             "internal",
			}
		}
	}

	if id == 1 {
		// P1 initiates the ring by sending first to prevent deadlock (otherwise all 3 would wait on <-inCh).
		// Sequence: internal -> send to P2 -> receive from P3 -> internal
		randomInternalTicks()

		clock.Send()
		eventsCh <- Event{process: id, internal_counter: clock.counter, kind: "send"}
		outCh <- Message{sender: id, ts: clock.counter}

		msg := <-inCh
		clock.Receive(msg.ts)
		eventsCh <- Event{process: id, internal_counter: clock.counter, kind: "recu"}

		randomInternalTicks()
	} else {
		// P2 and P3: internal -> receive -> internal -> send to next in ring
		randomInternalTicks()

		msg := <-inCh
		clock.Receive(msg.ts)
		eventsCh <- Event{process: id, internal_counter: clock.counter, kind: "recu"}

		randomInternalTicks()

		clock.Send()
		eventsCh <- Event{process: id, internal_counter: clock.counter, kind: "send"}
		outCh <- Message{sender: id, ts: clock.counter}
	}
}

func main() {
	// Ring topology channels: P1 -> P2 -> P3 -> P1
	ch1To2 := make(chan Message, 1)
	ch2To3 := make(chan Message, 1)
	ch3To1 := make(chan Message, 1)

	// Buffered channel collects events from all goroutines without blocking them
	eventsCh := make(chan Event, 50)
	var wg sync.WaitGroup

	wg.Add(3)
	go processNode(1, ch3To1, ch1To2, eventsCh, &wg)
	go processNode(2, ch1To2, ch2To3, eventsCh, &wg)
	go processNode(3, ch2To3, ch3To1, eventsCh, &wg)

	// Wait for all 3 processes to finish before closing the shared events channel
	wg.Wait()
	close(eventsCh)

	// Collect all recorded events into a slice
	var events []Event
	for ev := range eventsCh {
		events = append(events, ev)
	}

	// Sort events in ascending order using sort.Slice and the less function
	sort.Slice(events, func(i, j int) bool {
		return less(events[i], events[j])
	})

	fmt.Println("Recorded events sorted in ascending Lamport order:")
	for _, ev := range events {
		fmt.Printf("Clock: %2d | Process: P%d | Kind: %-8s\n",
			ev.internal_counter, ev.process, ev.kind)
	}
}
