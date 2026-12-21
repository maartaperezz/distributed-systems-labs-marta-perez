package main

import "fmt"

func main() {
	// Initialize a map storing name -> height (in cm)
	heights := map[string]int{
		"Andrei": 190,
		"Maria":  165,
		"Ion":    182,
		"Elena":  172,
		"George": 178,
		"Ana":    165,
	}

	// Maps in Go are unordered, so extract all keys (names) into a slice to sort them
	var names []string
	for name := range heights {
		names = append(names, name)
	}

	// Bubble sort the slice of names in descending order based on their height in the map
	n := len(names)
	for i := 0; i < n-1; i++ {
		for j := 0; j < n-i-1; j++ {
			// Compare the heights associated with each name; swap if the left one is shorter
			if heights[names[j]] < heights[names[j+1]] {
				names[j], names[j+1] = names[j+1], names[j]
			}
		}
	}

	// Print the names in descending order of height
	fmt.Println("People sorted by height (descending):")
	for _, name := range names {
		fmt.Printf("%s (%d cm)\n", name, heights[name])
	}
}
