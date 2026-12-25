package main

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
)

type Point struct {
	X float64
	Y float64
}

// Euclidean distance between two 2D points
func distance(a, b Point) float64 {
	dx := a.X - b.X
	dy := a.Y - b.Y
	return math.Sqrt(dx*dx + dy*dy)
}

// Reads number of robots and their initial (X, Y) coordinates from a file
func readRobotsFromFile(filename string) ([]Point, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	if !scanner.Scan() {
		return nil, fmt.Errorf("empty file")
	}

	n, err := strconv.Atoi(strings.TrimSpace(scanner.Text()))
	if err != nil || n <= 0 || n > 50 {
		return nil, fmt.Errorf("invalid number of robots (must be between 1 and 50)")
	}

	var robots []Point
	for i := 0; i < n && scanner.Scan(); i++ {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			return nil, fmt.Errorf("invalid coordinate format on line %d", i+2)
		}
		x, err1 := strconv.ParseFloat(fields[0], 64)
		y, err2 := strconv.ParseFloat(fields[1], 64)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("invalid float values on line %d", i+2)
		}
		robots = append(robots, Point{X: x, Y: y})
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return robots, nil
}

// Compresses robots whose positions are closer than epsilon into a single active position
func compressPositions(robots []Point, epsilon float64) []Point {
	var unique []Point
	for _, r := range robots {
		merged := false
		for _, u := range unique {
			if distance(r, u) < epsilon {
				merged = true
				break
			}
		}
		if !merged {
			unique = append(unique, r)
		}
	}
	return unique
}

func main() {
	// Read initial robot positions from file
	robots, err := readRobotsFromFile("robots.txt")
	if err != nil {
		fmt.Println("Error:", err)
		return
	}

	const (
		commRadius = 16.0 // Communication radius R (must connect the graph for global rendezvous)
		epsilon    = 1e-4 // Threshold to consider two positions identical
		maxIters   = 1000 // Safety limit to prevent infinite loops on disconnected topologies
	)

	fmt.Printf("Loaded %d robots: %v\n", len(robots), robots)
	fmt.Printf("Communication radius: %.2f\n\n", commRadius)

	// Compress initially identical positions if any exist
	robots = compressPositions(robots, epsilon)
	iteration := 0

	// Terminate when only 1 active robot position remains or max iterations is reached
	for len(robots) > 1 && iteration < maxIters {
		iteration++
		n := len(robots)

		// 1. Rebuild communication graph based on current distances (< commRadius)
		neighbors := make([][]int, n)
		for i := 0; i < n; i++ {
			for j := i + 1; j < n; j++ {
				if distance(robots[i], robots[j]) < commRadius { // if true, adds an edge between i and j
					neighbors[i] = append(neighbors[i], j)
					neighbors[j] = append(neighbors[j], i)
				}
			}
		}

		// Create directed channels between connected neighbors for this LCM round
		channels := make([][]chan Point, n)
		for i := 0; i < n; i++ {
			channels[i] = make([]chan Point, n)
			for _, nb := range neighbors[i] {
				channels[i][nb] = make(chan Point, 1)
			}
		}

		nextPositions := make([]Point, n)
		var wg sync.WaitGroup

		// 2. Execute Look-Compute-Move (LCM) cycle concurrently for each active robot
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(id int, currentPos Point) {
				defer wg.Done()

				// LOOK: send own position to neighbors and receive neighbors' positions
				for _, nb := range neighbors[id] {
					channels[id][nb] <- currentPos
				}

				sumX, sumY := currentPos.X, currentPos.Y
				for _, nb := range neighbors[id] {
					nbPos := <-channels[nb][id]
					sumX += nbPos.X
					sumY += nbPos.Y
				}

				// COMPUTE: average between own position and neighbors' positions
				count := float64(1 + len(neighbors[id]))
				newPos := Point{
					X: sumX / count,
					Y: sumY / count,
				}

				// MOVE: update position for the next iteration
				nextPositions[id] = newPos
			}(i, robots[i])
		}

		wg.Wait()

		// 3. Compress identical positions into a single active robot
		robots = compressPositions(nextPositions, epsilon)
	}

	if len(robots) == 1 {
		fmt.Printf("Rendezvous achieved in %d iterations!\n", iteration)
		fmt.Printf("Final meeting point: (%.4f, %.4f)\n", robots[0].X, robots[0].Y)
	} else {
		fmt.Printf("Stopped after %d iterations (no full rendezvous; %d clusters remain).\n",
			iteration, len(robots))
		for i, pos := range robots {
			fmt.Printf("Cluster %d position: (%.4f, %.4f)\n", i+1, pos.X, pos.Y)
		}
	}
}
