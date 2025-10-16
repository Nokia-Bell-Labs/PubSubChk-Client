/*
 * Copyright (c) 2021 IBM Corp and others.
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    https://www.eclipse.org/legal/epl-2.0/
 * and the Eclipse Distribution License is available at
 *   http://www.eclipse.org/org/documents/edl-v10.php.
 *
 * Contributors:
 *    Seth Hoenig
 *    Allan Stockdill-Mander
 *    Mike Robertson
 */

package mqtt

import (
	"log"
)

type (
	// Logger interface allows implementations to provide to this package any
	// object that implements the methods defined in it.
	Logger interface {
		Println(v ...interface{})
		Printf(format string, v ...interface{})
	}

	// NOOPLogger implements the logger that does not perform any operation
	// by default. This allows us to efficiently discard the unwanted messages.
	NOOPLogger struct{}
)

func (NOOPLogger) Println(v ...interface{})               {}
func (NOOPLogger) Printf(format string, v ...interface{}) {}

// Internal levels of library output that are initialised to print to standard output.
// You can override these to use your own logger if desired.

// StdLogger implements Logger using the standard library's log package.
type StdLogger struct {
	prefix string
	logger *log.Logger
}

func (l *StdLogger) Println(v ...interface{}) {
	l.logger.Println(append([]interface{}{l.prefix}, v...)...)
}

func (l *StdLogger) Printf(format string, v ...interface{}) {
	l.logger.Printf(l.prefix+" "+format, v...)
}

var (
	ERROR    Logger = NOOPLogger{} //&StdLogger{prefix: "[ERROR]", logger: log.New(os.Stdout, "", log.LstdFlags)}
	CRITICAL Logger = NOOPLogger{} //&StdLogger{prefix: "[CRITICAL]", logger: log.New(os.Stdout, "", log.LstdFlags)}
	WARN     Logger = NOOPLogger{} //&StdLogger{prefix: "[WARN]", logger: log.New(os.Stdout, "", log.LstdFlags)}
	DEBUG    Logger = NOOPLogger{} //&StdLogger{prefix: "[DEBUG]", logger: log.New(os.Stdout, "", log.LstdFlags)} //NOOPLogger{}
)
