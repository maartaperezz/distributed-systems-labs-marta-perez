package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func main() {
	fmt.Print("Enter a natural number: ")

	// Read a full line of text from standard input (keyboard)
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Scan()
	input := strings.TrimSpace(scanner.Text()) // Remove leading/trailing whitespace and newlines

	// Convert the input string to an integer and validate that it is a natural number (>= 0)
	n, err := strconv.Atoi(input)
	if err != nil || n < 0 {
		fmt.Println("Error: please enter a valid natural number (>= 0).")
		return
	}

	// Numbers less than 2 (0 and 1) are not prime
	if n < 2 {
		fmt.Printf("%d is NOT a prime number.\n", n)
		return
	}

	// Assume n is prime until we find a divisor
	isPrime := true

	// Optimization: we only need to check divisors up to sqrt(n) (i*i <= n).
	// If n has a factor larger than sqrt(n), it must also have a corresponding factor smaller than sqrt(n).
	for i := 2; i*i <= n; i++ {
		if n%i == 0 {
			isPrime = false
			break // Exit the loop early as soon as the first divisor is found
		}
	}

	if isPrime {
		fmt.Printf("%d IS a prime number.\n", n)
	} else {
		fmt.Printf("%d is NOT a prime number.\n", n)
	}
}
