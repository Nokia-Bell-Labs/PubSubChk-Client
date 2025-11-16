//go:build !trace
// +build !trace

package tracetest

import (
	"io"
	"time"
)

func StartFile(string, int) error                           { return nil }
func Start(io.Writer)                                       {}
func Mark(ts int64, code uint32, id string, arg uint64)     {}
func Stop(out string)                                       {}
func Dropped() uint64                                       { return 0 }
func StartMemLog(path string, interval time.Duration) error { return nil }
func StopMemLog(path string)                                {}
