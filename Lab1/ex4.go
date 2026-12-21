package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func main() {
	// Store a slice of float32 numbers in memory
	numbers := []float32{10.5, 23.1, 7.8, 45.0, 12.4, 9.9}
	fmt.Println("Original slice:", numbers)

	fmt.Printf("Enter an index to remove (0 to %d): ", len(numbers)-1)
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Scan()
	input := strings.TrimSpace(scanner.Text())

	// Convert input to integer and validate that it is within slice bounds
	index, err := strconv.Atoi(input)
	if err != nil || index < 0 || index >= len(numbers) {
		fmt.Println("Error: invalid index.")
		return
	}

	// Join elements before index with elements after index
	numbers = append(numbers[:index], numbers[index+1:]...) //'...' unpacks the second slice so append can merge its elements individually

	fmt.Println("Updated slice:", numbers)
}
