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

// NOTE: THIS CONSTRUCTION IS DEPRECATED
package packets

import (
	"bytes"
	"io"
)

// PingrespPacket is an internal representation of the fields of the
// Pingresp MQTT packet
type MembershipCheckrespPacket struct {
	FixedHeader

	ChkFlag    bool              //PubSubChk (DEPRECATED)
	MessageID  uint16            //PubSubChk (DEPRECATED)
	Signatures [][]byte          // //PubSubChk - List of aggregated signatures // (DEPRECATED)
	Proofs     map[string][]byte //PubSubChk - Topics and their membership proofs
}

type MultiAckrespPacket struct {
	FixedHeader

	ChkFlag    bool     //PubSubChk
	MessageID  uint16   //PubSubChk
	Signatures [][]byte // //PubSubChk - List of aggregated signatures
}

func (pr *MembershipCheckrespPacket) String() string {
	return pr.FixedHeader.String()
}

func (pr *MembershipCheckrespPacket) Write(w io.Writer) error {
	//PubSubChk
	var body bytes.Buffer
	var err error
	//PubSubChk
	if pr.ChkFlag {
		body.WriteByte(boolToByte(pr.ChkFlag) << 1)
		body.Write(encodeUint16(pr.MessageID))
		for _, signature := range pr.Signatures {
			body.Write(encodeBytes(signature))
		}
	}
	pr.FixedHeader.RemainingLength = body.Len()
	packet := pr.FixedHeader.pack()
	//PubSubChk - Writes the body (which was not there in the original protocol)
	packet.Write(body.Bytes())
	_, err = packet.WriteTo(w)

	return err
}

// Unpack decodes the details of a ControlPacket after the fixed
// header has been read
func (pr *MembershipCheckrespPacket) Unpack(b io.Reader) error {
	var err error
	options, err := decodeByte(b)
	if err != nil {
		return nil
	}
	//PubSubChk
	pr.ChkFlag = 1&(options>>1) > 0
	if pr.ChkFlag {
		pr.MessageID, err = decodeUint16(b)
		for signature, err := decodeBytes(b); err == nil && signature != nil; signature, err = decodeBytes(b) {
			pr.Signatures = append(pr.Signatures, signature)
		}
	}

	return err
}

// Details returns a Details struct containing the Qos and
// MessageID of this ControlPacket
func (pr *MembershipCheckrespPacket) Details() Details {
	return Details{Qos: 0, MessageID: pr.MessageID}
}

//-------------

func (pr *MultiAckrespPacket) String() string {
	return pr.FixedHeader.String()
}

func (pr *MultiAckrespPacket) Write(w io.Writer) error {
	//PubSubChk
	var body bytes.Buffer
	var err error
	//PubSubChk
	if pr.ChkFlag {
		body.WriteByte(boolToByte(pr.ChkFlag) << 1)
		body.Write(encodeUint16(pr.MessageID))
		for _, signature := range pr.Signatures {
			body.Write(encodeBytes(signature))
		}
	}
	pr.FixedHeader.RemainingLength = body.Len()
	packet := pr.FixedHeader.pack()
	//PubSubChk - Writes the body (which was not there in the original protocol)
	packet.Write(body.Bytes())
	_, err = packet.WriteTo(w)

	return err
}

// Unpack decodes the details of a ControlPacket after the fixed
// header has been read
func (pr *MultiAckrespPacket) Unpack(b io.Reader) error {
	var err error
	options, err := decodeByte(b)
	if err != nil {
		return nil
	}
	//PubSubChk
	pr.ChkFlag = 1&(options>>1) > 0
	if pr.ChkFlag {
		pr.MessageID, err = decodeUint16(b)
		for signature, err := decodeBytes(b); err == nil && signature != nil; signature, err = decodeBytes(b) {
			pr.Signatures = append(pr.Signatures, signature)
		}
	}

	return err
}

// Details returns a Details struct containing the Qos and
// MessageID of this ControlPacket
func (pr *MultiAckrespPacket) Details() Details {
	return Details{Qos: 0, MessageID: pr.MessageID}
}
