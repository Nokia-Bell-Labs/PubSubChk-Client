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
//NOTE: THIS CONSTRUCTION IS DEPRECATED
package packets

import (
	"bytes"
	"fmt"
	"io"
)

// MembershipCheckreqPacket is an internal representation of the fields of the
// Pingreq MQTT packet
type MembershipCheckreqPacket struct {
	FixedHeader

	MessageID uint16   //PubSubChk
	Topics    []string //PubSubChk
}
type MultiAckreqPacket struct {
	FixedHeader
	MessageID uint16   //PubSubChk
	Topics    []string //PubSubChk
	Clocks    []uint16 //PubSubChk
}

func (pr *MembershipCheckreqPacket) String() string {
	//TODO: Include the message ID and the type of ping
	return fmt.Sprintf("%s MessageID: %d", pr.FixedHeader, pr.MessageID) //PubSubChk
}

func (pr *MembershipCheckreqPacket) Write(w io.Writer) error {
	//PubSubChk - Body is new in PINGREQ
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
	packet.Write(body.Bytes()) //PubSubChk: Writes the body (which was not there in the original protocol)
	_, err = packet.WriteTo(w)

	return err
}

// PubSubChk - Handling of PINGREQ supported
// Unpack decodes the details of a ControlPacket after the fixed
// header has been read
func (pr *MembershipCheckreqPacket) Unpack(b io.Reader) error {
	var err error
	if err != nil {
		return nil
	}
	//PubSubChk check body only if FixedHeader has a given flag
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
func (pr *MembershipCheckreqPacket) Details() Details {
	return Details{Qos: pr.Qos, MessageID: pr.MessageID}
}

//--------

func (pr *MultiAckreqPacket) String() string {
	//TODO: Include the message ID and the type of ping
	return fmt.Sprintf("%s MessageID: %d", pr.FixedHeader, pr.MessageID) //PubSubChk
}

func (pr *MultiAckreqPacket) Write(w io.Writer) error {

	var body bytes.Buffer
	var err error

	body.Write(encodeUint16(pr.MessageID))
	if len(pr.Topics) != len(pr.Clocks) {
		err = fmt.Errorf("number of topics and clocks must be the same")
	}

	//check if len of topic and clocks is the same, then loop through in parallel
	for i, topic := range pr.Topics {
		body.Write(encodeString(topic))
		body.Write(encodeUint16(pr.Clocks[i]))
	}

	pr.FixedHeader.RemainingLength = body.Len()
	packet := pr.FixedHeader.pack()
	packet.Write(body.Bytes()) //PubSubChk: Writes the body (which was not there in the original protocol)
	_, err = packet.WriteTo(w)

	return err
}

// PubSubChk - Handling of PINGREQ supported
// Unpack decodes the details of a ControlPacket after the fixed
// header has been read
func (pr *MultiAckreqPacket) Unpack(b io.Reader) error {
	var err error
	if err != nil {
		return nil
	}
	//PubSubChk check body only if FixedHeader has a given flag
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
func (pr *MultiAckreqPacket) Details() Details {
	return Details{Qos: pr.Qos, MessageID: pr.MessageID}
}
