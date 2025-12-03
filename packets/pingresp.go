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
	"log"
)

// PingrespPacket is an internal representation of the fields of the
// Pingresp MQTT packet
type PingrespPacket struct {
	FixedHeader

	// ChkFlag    bool     //PubSubChk
	MessageID  uint16                    //PubSubChk
	Signatures map[string]MultiAckStruct // //PubSubChk - List of aggregated signatures
	Proofs     map[string][]byte         //PubSubChk - List of membership proofs
}
type MultiAckStruct struct {
	Clock     uint16
	Signature []byte
}

func (pr *PingrespPacket) String() string {
	return pr.FixedHeader.String()
}

func (pr *PingrespPacket) Write(w io.Writer) error {
	//PubSubChk
	var body bytes.Buffer
	var err error

	//I guess no need to unpack in the client?
	pr.FixedHeader.RemainingLength = body.Len()
	packet := pr.FixedHeader.pack()
	//PubSubChk - Writes the body (which was not there in the original protocol)
	packet.Write(body.Bytes())
	_, err = packet.WriteTo(w)

	return err
}

// Unpack decodes the details of a ControlPacket after the fixed
// header has been read
func (pr *PingrespPacket) Unpack(b io.Reader) error {
	var err error
	log.Println("Unpacking PingrespPacket - remaining length:", pr.RemainingLength)

	switch pr.Qos {
	case 0:
		log.Println("Regular Pingresp")
		return nil
	case 1:
		//membership proof
		log.Println("Unpacking membership proof")
		pr.MessageID, err = decodeUint16(b)
		if err != nil {
			return err
		}
		proofs := make(map[string][]byte)
		read := 2
		for read != pr.RemainingLength {
			log.Println("Remaining: ", pr.RemainingLength-read)
			var proof []byte
			var topic string
			topic, err = decodeString(b)
			if err != nil {
				return err
			}
			log.Println("Topic decoded", topic)
			proof, err = decodeBytes(b)
			if err != nil {
				return err
			}
			log.Println("Proof decoded", proof)
			proofs[topic] = proof
			read += 4 + len(proof) + len(topic) //2 bytes for length prefix + length of the proof
		}
		pr.Proofs = proofs
		return nil
	case 2:
		pr.MessageID, err = decodeUint16(b)
		pr.Signatures = make(map[string]MultiAckStruct)
		for read := 2; read != pr.RemainingLength; {
			topic, err := decodeString(b)
			if err != nil {
				return err
			}
			clock, err := decodeUint16(b)
			if err != nil {
				return err
			}
			signature, err := decodeBytes(b)
			if err != nil {
				return err
			}
			pr.Signatures[topic] = MultiAckStruct{Clock: clock, Signature: signature}
			read += 6 + len(topic) + len(signature)
		}
	default:
		err = fmt.Errorf("Qos field error")
		return err
	}
	return err
}

// Details returns a Details struct containing the Qos and
// MessageID of this ControlPacket
func (pr *PingrespPacket) Details() Details {
	return Details{Qos: pr.Qos, MessageID: pr.MessageID}
}
