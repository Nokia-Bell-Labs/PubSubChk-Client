package mqtt

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"log"
	"net/http"

	blst "github.com/supranational/blst/bindings/go"
	mt "github.com/txaty/go-merkletree"
)

// define custom types for signatures
type PublicKey = blst.P2Affine
type Signature = blst.P1Affine
type AggregateSignature = blst.P1Aggregate
type AggregatePublicKey = blst.P2Aggregate

const DST = "BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_PUBSUBCHK_NUL_"

type clocksVector = map[string]uint16

type extPubKey struct {
	key *PublicKey
}

func (t *extPubKey) Serialize() ([]byte, error) {
	return t.key.Compress(), nil //TODO PubSubChk: consider additionally saving client's PK as bytes in the client state (so that there is no need for conversion)
}

// helper function (if really needed)
func encodeUint16(num uint16) []byte {
	bytesResult := make([]byte, 2)
	binary.BigEndian.PutUint16(bytesResult, num)
	return bytesResult
}

func (c *client) membershipCheck(proofs map[string][]byte) map[string]bool {
	results := make(map[string]bool, len(c.topicRoots))

	topics := make([]string, 0, len(c.topicRoots))
	for topic := range c.topicRoots {
		topics = append(topics, topic)
	}
	//Client requests Get root hash for topic 1 and 2 Merkle trees in their latest version
	reqBodyMap := RootRequest{
		UserID: c.options.ClientID,
		Topics: topics, //list of topics to check
		//Generation: []uint32{0},
	}
	reqBodyBytes, err := json.Marshal(reqBodyMap)
	if err != nil {
		log.Printf("Error marshalling request body: %v", err)
	}
	resp, _ := http.Post("http://localhost:8443/root", "application/json", bytes.NewBuffer(reqBodyBytes))
	defer resp.Body.Close()

	var isMember map[string]RootHash
	err = json.NewDecoder(resp.Body).Decode(&isMember)
	if err != nil {
		log.Printf("Error decoding is_member: %v", err)
	}
	for topic, member := range isMember {
		if c.topicRoots[topic] == nil {
			c.topicRoots[topic] = make(map[uint16][]byte)
		}
		c.topicRoots[topic][member.Generation] = member.Hash //store the root hash for the topic
	}

	block := &extPubKey{key: new(PublicKey)}
	block.key = new(PublicKey).Uncompress(c.options.PublicKey)
	for topic, topicHash := range c.topicRoots {
		proof, err := DeserializeProof(proofs[topic])
		if err != nil {
			log.Println("Failed to deserialize proof for topic:", topic)
		}
		ok, err := mt.Verify(block, proof, topicHash[0], nil)
		if err != nil {
			log.Println("Generic error during verification:", err)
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

type RootRequest struct {
	UserID     string   `json:"user_id"`    //H(pk)
	Topics     []string `json:"topics"`     //empty: defaults to all topics/latest version
	Generation []uint32 `json:"generation"` //TODO: change to the hash of the last message (compliant with PKI logic)
}

// Struct for /root response (creates the set of root hashes and versions)
type RootHash struct {
	Hash       []byte
	Generation uint16
}
