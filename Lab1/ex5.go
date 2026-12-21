package main

import "fmt"

func main() {
	// Store the initial slice of strings in memory
	slice := []string{"Laboratorul", "de", "sisteme", "distribuite"}
	fmt.Println("Original slice:", slice)

	// Two-pointer technique to reverse the slice in place
	// 'left' starts at the first element (index 0), 'right' starts at the last element.
	// Move both pointers toward the center until they meet or cross.
	for left, right := 0, len(slice)-1; left < right; left, right = left+1, right-1 {
		// Swap elements simultaneously without needing a temporary variable
		slice[left], slice[right] = slice[right], slice[left]
	}

	fmt.Println("Reversed slice:", slice)
}
