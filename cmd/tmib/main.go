package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/lsafjasf/20261212/internal/tmib"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "validate":
		runValidate(os.Args[2:])
	case "bench":
		runBench(os.Args[2:])
	case "accuracy":
		runAccuracy(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: tmib <validate|bench|accuracy> [flags]")
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "tmib:", err)
	os.Exit(1)
}

func writeJSON(path string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		fail(err)
	}
	if path == "" || path == "-" {
		fmt.Println(string(data))
		return
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		fail(err)
	}
}

func runValidate(args []string) {
	fs := newFlagSet("validate")
	in := fs.String("in", "", "input .tmib file")
	out := fs.String("out", "-", "JSON report path (- for stdout)")
	points := fs.Bool("points", false, "include restored triangle points in the report")
	if err := fs.Parse(args); err != nil {
		fail(err)
	}
	if *in == "" {
		fail(fmt.Errorf("validate requires --in"))
	}
	buf, err := os.ReadFile(*in)
	if err != nil {
		fail(err)
	}
	report, err := tmib.Validate(buf)
	if err != nil {
		fail(err)
	}
	if !*points {
		report.TrianglePoints = nil
	}
	report.Flags = 0
	writeJSON(*out, report)
	if !report.OK {
		os.Exit(1)
	}
}
