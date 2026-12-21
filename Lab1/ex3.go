package main

import "fmt"

func main() {
	// Store the initial sequence of integers in a slice
	numbers := []int{12, 7, 24, 3, 18, 9, 40, 11}

	// Declare an empty slice to store the even numbers
	var evenNumbers []int

	// The blank identifier '_' ignores the index because we only need the value.
	for _, num := range numbers {
		// Check if the number is even
		if num%2 == 0 {
			evenNumbers = append(evenNumbers, num)
		}
	}

	fmt.Println("Original sequence:", numbers)
	fmt.Println("Even numbers:", evenNumbers)
}
