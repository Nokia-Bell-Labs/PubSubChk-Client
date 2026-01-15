package mqtt

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/eclipse/paho.mqtt.golang/tracetest"
	"github.com/eclipse/paho.mqtt.golang/tracetest/bintocsv"
	blst "github.com/supranational/blst/bindings/go"
	mt "github.com/txaty/go-merkletree"
)

// define custom types for signatures
type PublicKey = blst.P2Affine
type Signature = blst.P1Affine
type AggregateSignature = blst.P1Aggregate
type AggregatePublicKey = blst.P2Aggregate

const DST = "BLS_SIG_BLS12381G1_XMD:SHA-256_SSWU_RO_PUBSUBCHK_NUL_"
const clockThreshold = 10

type clocksVector = map[string]Clock //clocksVector is implemented for receivers (subscribers).
type Clock uint32                    //Clocks are elemnts of the clocksVector, representing the rolling clock for each publisher

func base(c Clock) uint16 {
	return uint16(c >> 16)
}
func mask(c Clock) uint16 {
	return uint16(c)
}
func pack(b, m uint16) Clock {
	return Clock(uint32(b)<<16 | uint32(m))
}

// returns updated rolling clock and whether
func Update(c Clock, latest uint16) (Clock, bool) {
	if c == 0 {
		log.Println("Initializing clock to", latest)
		return pack(latest, 1), false
	}
	b := base(c)
	m := mask(c)
	delta := uint16(latest - b)
	if delta == 0 {
		log.Println("Delta zero, duplicate message for base:", b)
		return c, true //shouldnt happen
	}
	if delta&0x8000 != 0 {
		//counter is behind
		distance := uint16(b - latest)
		if distance < clockThreshold {
			m |= 1 << distance //set the distance(th) bit of the mask to 1
			return pack(b, m), false
		}
		log.Println("WARNING: Clock too old! Received:", b, "Current:", latest)
		return c, true //throws error because it's too far behind
	}

	if delta >= clockThreshold { //if everything falls out of the mask, check if everything received
		outcome := m != (1<<clockThreshold - 1)
		// log.Println("Clock too advanced. Advancing base from", b, "to", latest, "missed messages?", outcome)
		return pack(latest, 1), outcome
	}
	expiring := (m >> (clockThreshold - delta)) & ((1 << delta) - 1)
	// log.Printf("Received %d, have mask %08b, base %08b - falling out %08b, masked by %08b\n", latest, m, b, (m >> (clockThreshold - delta)), (1<<delta - 1))
	missed := expiring != ((1 << delta) - 1)

	m = m<<delta | 1
	return pack(latest, m), missed

}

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
	tracetest.Mark(time.Now().UnixNano(), bintocsv.LookupRootRequestStarted, c.getClientID(), 0)
	resp, _ := http.Post(fmt.Sprintf("%s/root", TTPAddress), "application/json", bytes.NewBuffer(reqBodyBytes))
	defer resp.Body.Close()

	var isMember map[string]RootHash
	err = json.NewDecoder(resp.Body).Decode(&isMember)
	if err != nil {
		log.Printf("Error decoding is_member: %v", err)
	}
	tracetest.Mark(time.Now().UnixNano(), bintocsv.LookupRootRequestReceived, c.getClientID(), 0)

	for topic, member := range isMember {
		if c.topicRoots[topic] == nil {
			c.topicRoots[topic] = make(map[uint16][]byte)
		}
		c.topicRoots[topic][member.Generation] = member.Hash //store the root hash for the topic
	}
	tracetest.Mark(time.Now().UnixNano(), bintocsv.LookupProofValidationStarted, c.getClientID(), 0)
	block := &extPubKey{key: new(PublicKey)}
	block.key = new(PublicKey).Uncompress(c.options.PublicKey)
	for topic, topicHash := range c.topicRoots {
		proof, err := DeserializeProof(proofs[topic])
		if err != nil {
			log.Println("Failed to deserialize proof for topic:", topic)
		}
		curr := time.Now()
		ok, err := mt.Verify(block, proof, topicHash[0], nil)
		log.Println("Time spent verifying:", time.Since(curr))
		log.Println("Block:", block, "\nProof:", proof, "\nTopic root hash:", topicHash[0])
		if err != nil {
			log.Println("Generic error during verification:", err)
		} else {
			results[topic] = ok
		}
	}
	tracetest.Mark(time.Now().UnixNano(), bintocsv.LookupProofValidationDone, c.getClientID(), 0)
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

func ValidatePublish(message *packets.PublishPacket, client *client) bool {
	//tracetest.Mark(time.Now().UnixNano(), PublishRecvChkMetadataStarted, client.options.ClientID, uint64(message.MessageID))
	tracetest.Mark(time.Now().UnixNano(), PublishSigValidationStarted, client.options.ClientID, uint64(message.MessageID))
	data := append(append(message.Payload, message.PublicKey...), encodeUint16(message.Clock)...)
	// toVerify := sha256.Sum256(data)
	toVerify := data
	if (message.Signature == nil) || (message.PublicKey == nil) || data == nil {
		log.Println("WARNING: Missing signature or public key in the message!")
		return false
	}
	if new(Signature).VerifyCompressed(message.Signature, false, message.PublicKey, false, toVerify[:], []byte(DST)) {
		tracetest.Mark(time.Now().UnixNano(), PublishSigValidationDone, client.options.ClientID, uint64(message.MessageID))
		tracetest.Mark(time.Now().UnixNano(), PublishClockChkStarted, client.options.ClientID, uint64(message.MessageID))
		if checkClocks(client.publishersMap, message.PublicKey, message.TopicName, message.Clock, client.options.AsyncClocks) {
			tracetest.Mark(time.Now().UnixNano(), PublishClockChkDone, client.options.ClientID, uint64(message.MessageID))
			// log.Printf("[%s] %d: %s\n", message.TopicName, message.Clock, string(message.Payload))
			// tracetest.Mark(time.Now().UnixNano(), PubAckSigGenStarted, client.options.ClientID, uint64(message.MessageID))
			// pubAckPayload := append(message.Payload, encodeUint16(message.Clock)...)
			// // log.Println("PubAck payload:", pubAckPayload)
			// signature := new(Signature).Sign(client.options.SecretKey, pubAckPayload, []byte(DST)).Compress()
			// tracetest.Mark(time.Now().UnixNano(), PubAckSigGenDone, client.options.ClientID, uint64(message.MessageID))
			// m = messageFromPublish(message, ackChkFunc(ackInChan, client.persist, message, signature))
		} else {
			// log.Println("WARNING: Inconsistent clocks! ACK not sent")
			tracetest.Mark(time.Now().UnixNano(), PublishClockChkDone, client.options.ClientID, uint64(message.MessageID))
			return false
			// m = messageFromPublish(message, ackChkFunc(nil, nil, nil, nil))
		}
	} else {
		log.Println("WARNING: Signature verification failed! ACK not sent")
		tracetest.Mark(time.Now().UnixNano(), PublishSigValidationDone, client.options.ClientID, uint64(message.MessageID))
		return false
		// m = messageFromPublish(message, ackChkFunc(nil, nil, nil, nil))
	}
	return true
}
