package main

import "fmt"

func main() {
	// Original map storing employee name -> department_id
	employees := map[string]int{
		"Ana Popescu":      1,
		"Mihai Ionescu":    2,
		"Bogdan Radu":      1,
		"Elena Dumitrescu": 3,
		"Cristian Vasile":  2,
		"Ioana Enache":     1,
	}

	// New map to group employees by department
	// key = department_id (int), value = slice of employee names ([]string)
	departments := make(map[int][]string)

	for name, deptID := range employees {
		// Append the employee name to the slice corresponding to their department ID.
		// In Go, appending to a nil slice (when the key doesn't exist yet) works automatically.
		departments[deptID] = append(departments[deptID], name)
	}

	// Print each department and its list of employees
	for deptID, staff := range departments {
		fmt.Printf("Department %d: %v\n", deptID, staff)
	}
}
