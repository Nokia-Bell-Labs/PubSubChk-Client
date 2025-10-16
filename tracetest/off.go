//go:build !trace
// +build !trace

package tracetest

import "io"

func StartFile(string, int) error                       { return nil }
func Start(io.Writer)                                   {}
func Mark(ts int64, code uint32, id string, arg uint64) {}
func Stop(out string)                                   {}
func Dropped() uint64                                   { return 0 }
