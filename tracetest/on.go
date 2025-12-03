//go:build trace
// +build trace

package tracetest

import (
	"bufio"
	"encoding/binary"
	"io"
	"log"
	"os"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.mqtt.golang/tracetest/bintocsv"
)

type Event struct {
	tsNS int64  // ns since start (monotonic)
	code uint32 // reason code
	id   string // text reason code
	arg  uint64 // optional (e.g. message ID)
}

var (
	ch      chan Event
	done    chan struct{}
	started atomic.Int32
	dropped atomic.Uint64
	t0      time.Time
	writer  *bufio.Writer
)

// StartFile creates/overwrites a file and starts the background writer.
func StartFile(path string, bufBytes int) error {
	log.Println("tracetest started - using path", path)
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(f, bufBytes)
	Start(bw)

	go func() {
		<-done
		_ = bw.Flush()
		_ = f.Close()
	}()
	return nil
}

// Start attaches a writer and starts the tracing goroutine.
func Start(w io.Writer) {
	if !started.CompareAndSwap(0, 1) {
		return
	}
	t0 = time.Now()
	writer, _ = w.(*bufio.Writer)
	if writer == nil {
		writer = bufio.NewWriterSize(w, 1<<20)
	}
	ch = make(chan Event, 1<<16)
	done = make(chan struct{})

	// Optional tiny header: magic + version + t0.UnixNano()
	go func() {
		defer close(done)
		header := make([]byte, 16)
		copy(header[:8], []byte("TRCE\x00\x00\x00\x01")) // "TRCE" + version 1
		binary.LittleEndian.PutUint64(header[8:], uint64(t0.UnixNano()))
		_, _ = writer.Write(header)

		buf := make([]byte, 64) // tsNS(8) | code(4) | id(var) | arg(8)
		for e := range ch {
			idx := 0
			binary.LittleEndian.PutUint16(buf[0:2], uint16(len(e.id)))
			idx += 2
			copy(buf[idx:idx+len(e.id)], e.id)
			idx += len(e.id)
			binary.LittleEndian.PutUint64(buf[idx:idx+8], uint64(e.tsNS))
			idx += 8
			binary.LittleEndian.PutUint32(buf[idx:idx+4], e.code)
			idx += 4
			binary.LittleEndian.PutUint64(buf[idx:idx+8], e.arg)
			idx += 8
			_, _ = writer.Write(buf[:idx])
			if writer.Size() > 100<<20 {
				log.Println(writer.Size())
			}
		}
		_ = writer.Flush()
	}()
}

// Mark records an event; drops if the channel is full.
func Mark(ts int64, code uint32, id string, arg uint64) {
	if started.Load() == 0 {
		return
	}
	// ts := time.Now().UnixNano()
	select {
	case ch <- Event{tsNS: ts, code: code, id: id, arg: arg}:
	default:
		dropped.Add(1)
	}
}

// Stop flushes and shuts down the tracer. Then converts the bin to CSV for convenience.
func Stop(path string) {
	if started.CompareAndSwap(1, 0) {
		close(ch)
		<-done
		if err := bintocsv.Convert(path, path+".csv"); err != nil {
			log.Printf("Error converting trace to CSV: %v", err)
		}
	}
}

// Dropped returns the number of events discarded.
func Dropped() uint64 { return dropped.Load() }

var (
	memStarted atomic.Int32
	memStopCh  chan struct{}
	memDone    chan struct{}
)

// StartMemLog creates/overwrites a mem log file and starts periodic sampling.
// Call once per process (publisher OR subscriber).
func StartMemLog(path string, interval time.Duration) error {
	if !memStarted.CompareAndSwap(0, 1) {
		// already started
		return nil
	}

	f, err := os.Create(path)
	if err != nil {
		memStarted.Store(0)
		return err
	}
	log.Println("mem log file:", f.Name())

	bw := bufio.NewWriterSize(f, 10<<20)
	memStopCh = make(chan struct{})
	memDone = make(chan struct{})

	// Write header immediately and flush
	header := make([]byte, 4+8)
	copy(header[0:4], []byte("MEM1"))
	binary.LittleEndian.PutUint64(header[4:12], uint64(time.Now().UnixNano()))

	if _, err := bw.Write(header); err != nil {
		_ = f.Close()
		memStarted.Store(0)
		return err
	}

	// Flush header immediately so file isn't empty
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		memStarted.Store(0)
		return err
	}

	t0 := time.Now()

	go func() {
		defer close(memDone)
		defer bw.Flush()
		defer f.Close()

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		// record: tsNS (int64) + HeapAlloc + HeapObjects + Sys
		rec := make([]byte, 8+8+8+8)

		for {
			select {
			case <-ticker.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)

				tsNS := time.Since(t0).Nanoseconds()
				binary.LittleEndian.PutUint64(rec[0:8], uint64(tsNS))
				binary.LittleEndian.PutUint64(rec[8:16], ms.HeapAlloc)
				binary.LittleEndian.PutUint64(rec[16:24], ms.HeapObjects)
				binary.LittleEndian.PutUint64(rec[24:32], ms.Sys)
				_, _ = bw.Write(rec)

			case <-memStopCh:
				_ = bw.Flush()
				return
			}
		}

	}()

	return nil
}

// StopMemLog stops sampling, waits for flush/close, then converts to CSV.
func StopMemLog(path string) {
	if memStarted.CompareAndSwap(1, 0) {
		// signal goroutine to exit
		close(memStopCh)
		// wait for it to flush & close the file
		<-memDone

		if err := bintocsv.ConvertMemLog(path, path+".csv"); err != nil {
			log.Printf("Error converting mem log to CSV: %v", err)
		}
	}
}
