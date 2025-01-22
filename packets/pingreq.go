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
 *    Allan Stockdill-Mander
 */

package packets

import (
	"bytes"
	"fmt"
	"io"
)

// PingreqPacket is an internal representation of the fields of the
// Pingreq MQTT packet
type PingreqPacket struct {
	FixedHeader

	MessageID uint16
	Topics    []string
}

func (pr *PingreqPacket) String() string {
	return fmt.Sprintf("%s MessageID: %d", pr.FixedHeader, pr.MessageID)
}

func (pr *PingreqPacket) Write(w io.Writer) error {
	var body bytes.Buffer
	var err error

	if pr.Retain { // Use Retain field to store ChkFlag
		body.Write(encodeUint16(pr.MessageID))
		for _, topic := range pr.Topics {
			body.Write(encodeString(topic))
		}
	}
	pr.FixedHeader.RemainingLength = body.Len()
	packet := pr.FixedHeader.pack()
	packet.Write(body.Bytes())
	_, err = packet.WriteTo(w)

	return err
}

// Unpack decodes the details of a ControlPacket after the fixed
// header has been read
func (pr *PingreqPacket) Unpack(b io.Reader) error {
	var err error
	if err != nil {
		return nil
	}
	if pr.Retain { // Use Retain field to store ChkFlag
		pr.MessageID, err = decodeUint16(b)
		for topic, err := decodeString(b); err == nil && topic != ""; topic, err = decodeString(b) {
			pr.Topics = append(pr.Topics, topic)
		}
	}

	return err
}

// Details returns a Details struct containing the Qos and
// MessageID of this ControlPacket
func (pr *PingreqPacket) Details() Details {
	return Details{Qos: 0, MessageID: pr.MessageID}
}
