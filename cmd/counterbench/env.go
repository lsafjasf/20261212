package main

import "runtime"

func runtimeGOOS() string    { return runtime.GOOS }
func runtimeGOARCH() string  { return runtime.GOARCH }
func runtimeVersion() string { return runtime.Version() }
func runtimeCPUs() int       { return runtime.NumCPU() }
