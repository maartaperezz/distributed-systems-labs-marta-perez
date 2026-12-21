package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func main() {
	// Store the array of natural numbers in memory
	arr := [6]int{2, 7, 11, 8, 4, 9}
	fmt.Println("Array:", arr)

	// Read the target sum 's' from standard input (keyboard)
	fmt.Print("Enter target sum s: ")
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Scan()
	input := strings.TrimSpace(scanner.Text())

	s, err := strconv.Atoi(input)
	if err != nil {
		fmt.Println("Error: please enter a valid integer.")
		return
	}

	// Map storing value -> index for O(1) average-time lookups.
	// This allows finding all valid pairs in a single pass: O(n) total time complexity.
	seen := make(map[int]int)

	fmt.Println("Pairs of indices summing to", s, ":")
	for i, num := range arr {
		// Calculate the complement needed to reach the target sum 's'
		complement := s - num

		// Check if the complement was already seen earlier in the array
		if prevIndex, exists := seen[complement]; exists {
			fmt.Printf("%d %d\n", prevIndex, i)
		}

		// Store the current number and its index for future lookups
		seen[num] = i
	}
}
