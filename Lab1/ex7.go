package main

import (
	"bufio"
	"fmt"
	"os"
)

func main() {
	// Open the input file
	file, err := os.Open("words.txt")
	if err != nil {
		fmt.Println("Error opening file:", err)
		return
	}
	// 'defer' schedules file.Close() to run automatically right before main() exits
	defer file.Close()

	// Configure scanner to read word by word instead of line by line
	scanner := bufio.NewScanner(file)
	scanner.Split(bufio.ScanWords)

	// Store all words read from the file in a slice
	var words []string
	for scanner.Scan() {
		words = append(words, scanner.Text())
	}

	// Check if any error occurred while reading the file
	if err := scanner.Err(); err != nil {
		fmt.Println("Error reading file:", err)
		return
	}

	// Count frequency of each word using a map
	counts := make(map[string]int)
	for _, word := range words {
		counts[word]++
	}

	fmt.Println("Words read:", words)
	fmt.Println("Word frequencies:")
	for word, count := range counts {
		fmt.Printf("%s: %d\n", word, count)
	}
}
