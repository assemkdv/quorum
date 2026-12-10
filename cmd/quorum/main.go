package main

import (
	"fmt"
	"os"
)

// usage prints how to use quorum. It goes to stderr because we only show it
// when the person typed something wrong.
func usage() {
	fmt.Fprintln(os.Stderr, "usage: quorum run [flags] -- <command>")
}

func main() {
	// os.Args[0] is the program's name, so fewer than 2 items means
	// the person typed no command at all.
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "run":
		fmt.Println("run: not implemented yet")
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}
