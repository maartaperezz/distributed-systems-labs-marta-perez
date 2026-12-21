package main

import "fmt"

func main() {
	// Declare and initialize an array of 6 integers
	arr := [6]int{42, 15, 8, 99, 23, 4}
	fmt.Println("Original array:", arr)

	n := len(arr)

	// Bubble sort in ascending order
	for i := 0; i < n-1; i++ {
		for j := 0; j < n-i-1; j++ {
			if arr[j] > arr[j+1] {
				// In GO there is no need for a temporary variable
				arr[j], arr[j+1] = arr[j+1], arr[j]
			}
		}
	}

	fmt.Println("Sorted array:", arr)
}
