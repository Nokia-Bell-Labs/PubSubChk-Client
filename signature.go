package mqtt

import (
	"bytes"
	"encoding/binary"
	"log"

	blst "github.com/supranational/blst/bindings/go"
	mt "github.com/txaty/go-merkletree"
)

// define custom types for signatures
type PublicKey = blst.P2Affine
type Signature = blst.P1Affine
type AggregateSignature = blst.P1Aggregate
type AggregatePublicKey = blst.P2Aggregate

const DST = "BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_NUL_"

type clocksVector = map[string]uint16

type extPubKey struct {
	key *PublicKey
}

func (t *extPubKey) Serialize() ([]byte, error) {
	return t.key.Serialize(), nil //TODO PubSubChk: consider additionally saving client's PK as bytes in the client state (so that there is no need for conversion)
}

// helper function (if really needed)
func encodeUint16(num uint16) []byte {
	bytesResult := make([]byte, 2)
	binary.BigEndian.PutUint16(bytesResult, num)
	return bytesResult
}

func membershipCheck(topicHashes map[string][]byte, pubkey *PublicKey, proofs map[string][]byte) map[string]bool {
	results := make(map[string]bool, len(topicHashes))

	block := &extPubKey{key: new(PublicKey)}
	block.key = pubkey
	for topic, topicHash := range topicHashes {
		proof, err := DeserializeProof(proofs[topic])
		if err != nil {
			log.Println("Failed to deserialize proof for topic:", topic)
		}
		ok, err := mt.Verify(block, proof, topicHash, nil)
		if err != nil {
			log.Println("Err:", err)
		} else {
			results[topic] = ok
		}
	}
	return results
}

func SerializeProof(p *mt.Proof) ([]byte, error) {
	buf := new(bytes.Buffer)

	// Write the number of siblings
	if err := binary.Write(buf, binary.BigEndian, uint32(len(p.Siblings))); err != nil {
		return nil, err
	}

	// Write each sibling: first its length, then its bytes
	for _, sib := range p.Siblings {
		if err := binary.Write(buf, binary.BigEndian, uint32(len(sib))); err != nil {
			return nil, err
		}
		if _, err := buf.Write(sib); err != nil {
			return nil, err
		}
	}

	// Write the Path field
	if err := binary.Write(buf, binary.BigEndian, p.Path); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func DeserializeProof(data []byte) (*mt.Proof, error) {
	buf := bytes.NewReader(data)
	var numSiblings uint32

	// Read number of siblings
	if err := binary.Read(buf, binary.BigEndian, &numSiblings); err != nil {
		return nil, err
	}

	siblings := make([][]byte, numSiblings)
	for i := uint32(0); i < numSiblings; i++ {
		var sibLen uint32
		if err := binary.Read(buf, binary.BigEndian, &sibLen); err != nil {
			return nil, err
		}
		sib := make([]byte, sibLen)
		if _, err := buf.Read(sib); err != nil {
			return nil, err
		}
		siblings[i] = sib
	}

	var path uint32
	if err := binary.Read(buf, binary.BigEndian, &path); err != nil {
		return nil, err
	}

	return &mt.Proof{
		Siblings: siblings,
		Path:     path,
	}, nil
}
