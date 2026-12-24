// Command swarm-hive-index generates the public index from a local Hive checkout.
// It is build tooling, not a subcommand of the distributed swarm binary.
package main

import (
	"fmt"
	"os"

	"github.com/division-sh/swarm/internal/cliapp"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: swarm-hive-index <hive-directory> <description-file>")
		os.Exit(2)
	}
	file, err := os.Open(os.Args[2])
	if err == nil {
		err = cliapp.GenerateHiveIndex(os.Args[1], file, os.Stdout)
		file.Close()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
