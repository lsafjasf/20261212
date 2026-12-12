package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "write":
		err = runWrite(os.Args[2:])
	case "scan":
		err = runScan(os.Args[2:])
	case "follow":
		err = runFollow(os.Args[2:])
	case "replicate":
		err = runReplicate(os.Args[2:])
	case "acceptance":
		err = runAcceptance(os.Args[2:])
	case "version":
		fmt.Println("tailreplica 1.0")
		return
	case "help", "-h", "--help":
		usage()
		return
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "tailreplica: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: tailreplica <command> [options]

commands:
  write      append committed transactions to a primary WAL
  scan       validate and summarize the complete prefix of a WAL
  follow     tail a WAL and invoke the committed-transaction callback
  replicate  copy a validated committed prefix into a read-only replica
  acceptance run the tail-scan and catch-up contract checks
`)
}

func newFlagSet(name string) *flag.FlagSet {
	return flag.NewFlagSet(name, flag.ContinueOnError)
}
