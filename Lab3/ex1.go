package main

import (
	"fmt"
	"math/rand"
	"time"
)

// Clock stores the deviation (offset) from real time
type Clock struct {
	offset time.Duration
}

func (c Clock) Now() time.Time {
	return time.Now().Add(c.offset)
}

// Calculates the offset theta and round-trip delay delta using Cristian's Algorithm
func estimate(t1, t2, t3, t4 time.Time) (theta, delta time.Duration) {
	// delta = (T4 - T1) - (T3 - T2)
	delta = t4.Sub(t1) - t3.Sub(t2)

	// theta = ((T2 - T1) + (T3 - T4)) / 2
	theta = (t2.Sub(t1) + t3.Sub(t4)) / 2

	return theta, delta
}

func measure(cClock, sClock Clock) (theta, delta time.Duration) {
	// Request
	t1 := cClock.Now()
	time.Sleep(3*time.Millisecond + time.Duration(rand.Intn(10))*time.Millisecond)
	t2 := sClock.Now()

	// Server processing between 5 and 20 ms
	time.Sleep(5*time.Millisecond + time.Duration(rand.Intn(20))*time.Millisecond)
	t3 := sClock.Now()

	// Response
	time.Sleep(3*time.Millisecond + time.Duration(rand.Intn(10))*time.Millisecond)
	t4 := cClock.Now()

	return estimate(t1, t2, t3, t4)
}

func main() {
	// Server has the true reference time (offset = 0)
	serverClock := Clock{offset: 0}

	// Client starts with an initial skew of +500ms ahead of real time
	initialOffset := 500 * time.Millisecond
	clientClock := Clock{offset: initialOffset}

	fmt.Printf("Initial client offset: %v\n\n", clientClock.offset)

	// (a) Single measurement and clock adjustment
	thetaA, deltaA := measure(clientClock, serverClock)
	adjustedClockA := Clock{offset: clientClock.offset + thetaA}

	fmt.Println("--- Part (a): Single Measurement ---")
	fmt.Printf("Estimated theta: %v | Round-trip delta: %v\n", thetaA, deltaA)
	fmt.Printf("Remaining offset after adjustment: %v (decreased from %v)\n\n",
		adjustedClockA.offset, initialOffset)

	// (b) Repeat 10 times with the same initial offset and pick the minimum delta
	fmt.Println("--- Part (b): 10 Measurements (Minimum Delta Selection) ---")
	var minDelta time.Duration
	var bestTheta time.Duration

	for i := 1; i <= 10; i++ {
		theta, delta := measure(clientClock, serverClock)
		fmt.Printf("Run %2d -> theta: %v, delta: %v\n", i, theta, delta)

		if i == 1 || delta < minDelta {
			minDelta = delta
			bestTheta = theta
		}
	}

	adjustedClockB := Clock{offset: clientClock.offset + bestTheta}
	fmt.Printf("\nMinimum delta found: %v (corresponding theta: %v)\n", minDelta, bestTheta)
	fmt.Printf("Remaining offset using min delta: %v (compare with part a: %v)\n",
		adjustedClockB.offset, adjustedClockA.offset)
}
