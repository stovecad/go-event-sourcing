package main

import (
	"os"

	"github.com/stovecad/go-event-sourcing/internal/esbench"
)

func main() { os.Exit(esbench.Run(os.Args[1:], os.Stdout, os.Stderr)) }
