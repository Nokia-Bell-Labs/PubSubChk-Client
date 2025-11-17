package bintocsv

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"os"
)

const (
	ConnectStarted                      uint32 = 1
	ConnackRcvd                         uint32 = 3
	ConnectDone                         uint32 = 2
	PublishStarted                      uint32 = 4
	PublishSent                         uint32 = 5
	PublishDone                         uint32 = 6
	SubscribeStarted                    uint32 = 7
	SubscribeDone                       uint32 = 8
	PublishRecvStarted                  uint32 = 9
	PublishClockChkStarted              uint32 = 10
	PublishClockChkDone                 uint32 = 11
	PublishSigValidationStarted         uint32 = 12
	PublishSigValidationDone            uint32 = 13
	PubAckSigGenStarted                 uint32 = 14
	PubAckSigGenDone                    uint32 = 15
	PubAckSent                          uint32 = 16
	PublishRecvDone                     uint32 = 17
	LookupStarted                       uint32 = 18
	LookupReceivedFromBroker            uint32 = 19
	LookupRootRequestStarted            uint32 = 20
	LookupRootRequestReceived           uint32 = 21
	LookupProofValidationStarted        uint32 = 22
	LookupProofValidationDone           uint32 = 23
	LookupDone                          uint32 = 24
	MultiAckStarted                     uint32 = 25
	MultiAckReceivedFromBroker          uint32 = 26
	MultiAckPubkeyRequestStarted        uint32 = 27
	MultiAckPubkeyRequestReceived       uint32 = 28
	MultiAckValidationStarted           uint32 = 29
	MultiAckValidationDone              uint32 = 30
	MultiAckDone                        uint32 = 31
	PingReqStarted                      uint32 = 32
	PingReqDone                         uint32 = 33
	PublishChkMetadataGenerationStarted uint32 = 34
	PublishChkMetadataGenerationDone    uint32 = 35
	PublishPubackReceived               uint32 = 36
	SubscribeSent                       uint32 = 37
	SubscribeReceived                   uint32 = 38
	SubscribeFetchMetadataStarted       uint32 = 39
	SubscribeFetchMetadataDone          uint32 = 40
	PublishRecvChkMetadataStarted       uint32 = 41
	PublishRecvChkMetadataDone          uint32 = 44
	PublishFired                        uint32 = 0
	PublishDropped                      uint32 = 42
	PublishSkipped                      uint32 = 43
)

var Codes = map[uint32]string{
	ConnectStarted:                      "ConnectStarted",
	ConnackRcvd:                         "ConnackRcvd",
	ConnectDone:                         "ConnectDone",
	PublishStarted:                      "PublishStarted",
	PublishSent:                         "PublishSent",
	PublishDone:                         "PublishDone",
	SubscribeStarted:                    "SubscribeStarted",
	SubscribeDone:                       "SubscribeDone",
	PublishRecvStarted:                  "PublishRecvStarted",
	PublishClockChkStarted:              "PublishClockChkStarted",
	PublishClockChkDone:                 "PublishClockChkDone",
	PublishSigValidationStarted:         "PublishSigValidationStarted",
	PublishSigValidationDone:            "PublishSigValidationDone",
	PubAckSigGenStarted:                 "PubAckSigGenStarted",
	PubAckSigGenDone:                    "PubAckSigGenDone",
	PubAckSent:                          "PubAckSent",
	PublishRecvDone:                     "PublishRecvDone",
	LookupStarted:                       "LookupStarted",
	LookupReceivedFromBroker:            "LookupReceivedFromBroker",
	LookupRootRequestStarted:            "LookupRootRequestStarted",
	LookupRootRequestReceived:           "LookupRootRequestReceived",
	LookupProofValidationStarted:        "LookupProofValidationStarted",
	LookupProofValidationDone:           "LookupProofValidationDone",
	LookupDone:                          "LookupDone",
	MultiAckStarted:                     "MultiAckStarted",
	MultiAckReceivedFromBroker:          "MultiAckReceivedFromBroker",
	MultiAckPubkeyRequestStarted:        "MultiAckPubkeyRequestStarted",
	MultiAckPubkeyRequestReceived:       "MultiAckPubkeyRequestReceived",
	MultiAckValidationStarted:           "MultiAckValidationStarted",
	MultiAckValidationDone:              "MultiAckValidationDone",
	MultiAckDone:                        "MultiAckDone",
	PingReqStarted:                      "PingReqStarted",
	PingReqDone:                         "PingReqDone",
	PublishChkMetadataGenerationStarted: "PublishChkMetadataGenerationStarted",
	PublishChkMetadataGenerationDone:    "PublishChkMetadataGenerationDone",
	PublishPubackReceived:               "PublishPubackReceived",
	SubscribeSent:                       "SubscribeSent",
	SubscribeReceived:                   "SubscribeReceived",
	SubscribeFetchMetadataStarted:       "SubscribeFetchMetadataStarted",
	SubscribeFetchMetadataDone:          "SubscribeFetchMetadataDone",
	PublishRecvChkMetadataStarted:       "PublishRecvChkMetadataStarted",
	PublishFired:                        "PublishFired",
	PublishDropped:                      "PublishDropped",
	PublishSkipped:                      "PublishSkipped",
	PublishRecvChkMetadataDone:          "PublishRecvChkMetadataDone",
}

// ConvertMemLog converts a binary memory log file to CSV format.
func ConvertMemLog(in string, out string) error {
	inf, err := os.Open(in)
	if err != nil {
		return fmt.Errorf("open input: %w", err)
	}
	defer inf.Close()

	var w io.Writer = os.Stdout
	if out != "" {
		of, err := os.Create(out)
		if err != nil {
			return fmt.Errorf("create output: %w", err)
		}
		defer of.Close()
		w = of
	}
	bw := bufio.NewWriterSize(w, 1<<20)
	defer bw.Flush()

	r := bufio.NewReaderSize(inf, 1<<20)

	// Read & validate header (12 bytes: magic + timestamp)
	header := make([]byte, 12)
	if _, err := io.ReadFull(r, header); err != nil {
		return fmt.Errorf("reading header: %w", err)
	}
	if string(header[:4]) != "MEM1" {
		return fmt.Errorf("bad magic: %q (expected MEM1)", header[:4])
	}

	t0 := int64(binary.LittleEndian.Uint64(header[4:12]))

	// CSV header
	fmt.Fprintln(bw, "timestamp_ns,elapsed_ns,heap_alloc_bytes,heap_objects,sys_bytes")

	// Each record is 32 bytes: tsNS(8) + HeapAlloc(8) + HeapObjects(8) + Sys(8)
	rec := make([]byte, 32)
	for {
		_, err := io.ReadFull(r, rec)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read record: %w", err)
		}

		elapsedNS := int64(binary.LittleEndian.Uint64(rec[0:8]))
		heapAlloc := binary.LittleEndian.Uint64(rec[8:16])
		heapObjects := binary.LittleEndian.Uint64(rec[16:24])
		sys := binary.LittleEndian.Uint64(rec[24:32])

		// Calculate absolute timestamp
		absTimestamp := t0 + elapsedNS

		fmt.Fprintf(bw, "%d,%d,%d,%d,%d\n",
			absTimestamp, elapsedNS, heapAlloc, heapObjects, sys)
	}

	return nil
}

func Convert(in string, out string) error {
	inf, err := os.Open(in)
	if err != nil {
		log.Fatal(err)
	}
	defer inf.Close()

	var w io.Writer = os.Stdout
	if out != "" {
		of, err := os.Create(out)
		if err != nil {
			log.Fatal(err)
		}
		defer of.Close()
		w = of
	}
	bw := bufio.NewWriterSize(w, 1<<20)
	defer bw.Flush()

	r := bufio.NewReaderSize(inf, 1<<20)

	// Read & validate header (16 bytes)
	header := make([]byte, 16)
	if _, err := io.ReadFull(r, header); err != nil {
		log.Fatalf("reading header: %v", err)
	}
	if string(header[:4]) != "TRCE" && string(header[:4]) != "MEM1" {
		log.Fatalf("bad magic: %q", header[:4])
	}
	// t0 := int64(binary.LittleEndian.Uint64(header[8:16]))
	// CSV header
	fmt.Fprintln(bw, "id,timestamp,code,reason,arg")

	// Record buffer: 28 bytes (+ var string)
	rec := make([]byte, 28)
	for {
		_, err := io.ReadFull(r, rec)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			log.Fatalf("read record: %v", err)
		}
		idLen := binary.LittleEndian.Uint16(rec[0:2])
		idx := 2
		id := ""
		if idLen > 0 && int(idx+int(idLen)) <= len(rec) {
			id = string(rec[idx : idx+int(idLen)])
		}
		idx += int(idLen)
		ts := int64(binary.LittleEndian.Uint64(rec[idx : idx+8]))
		idx += 8
		code := binary.LittleEndian.Uint32(rec[idx : idx+4])
		idx += 4
		arg := binary.LittleEndian.Uint64(rec[idx : idx+8])
		reason := Codes[code]
		fmt.Fprintf(bw, "%s,%d,%d,%s,%d\n", id, ts, code, reason, arg)
	}
	return nil
}
