package main

import (
	"fmt"
	"os"
	_ "time/tzdata" // the runtime image has no zoneinfo; exchanges use local time zones

	"github.com/bardrop/alert-engine/cmd"
)

func main() {
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
