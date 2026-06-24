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
	"container/list"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/eclipse/paho.mqtt.golang/tracetest"
)

// route is a type which associates MQTT Topic strings with a
// callback to be executed upon the arrival of a message associated
// with a subscription to that topic.
type route struct {
	topic    string
	callback MessageHandler
}

// match takes a slice of strings which represent the route being tested having been split on '/'
// separators, and a slice of strings representing the topic string in the published message, similarly
// split.
// The function determines if the topic string matches the route according to the MQTT topic rules
// and returns a boolean of the outcome
func match(route []string, topic []string) bool {
	if len(route) == 0 {
		return len(topic) == 0
	}

	if len(topic) == 0 {
		return route[0] == "#"
	}

	if route[0] == "#" {
		return true
	}

	if (route[0] == "+") || (route[0] == topic[0]) {
		return match(route[1:], topic[1:])
	}
	return false
}

func routeIncludesTopic(route, topic string) bool {
	splitedRoute := routeSplit(route)
	splitedTopic := strings.Split(topic, "/")

	if isUnmatchedWildcardFilter(splitedRoute, splitedTopic) {
		return false
	}

	return match(splitedRoute, splitedTopic)
}

func isUnmatchedWildcardFilter(route, topic []string) bool {
	// ignores unexpected situations by returning false.
	if len(route) == 0 || len(topic) == 0 {
		return false
	}
	if route[0] == "" || topic[0] == "" {
		return false
	}

	if route[0] != "#" && route[0] != "+" {
		return false
	}

	// considers the following statement from MQTT v3.1.1 specification:
	// The Server MUST NOT match Topic Filters starting with a wildcard character (# or +)
	// with Topic Names beginning with a $ character [MQTT-4.7.2-1].
	if []rune(topic[0])[0] == '$' {
		return true
	}

	return false
}

// removes $share and sharename when splitting the route to allow
// shared subscription routes to correctly match the topic
func routeSplit(route string) []string {
	var result []string
	if strings.HasPrefix(route, "$share") {
		result = strings.Split(route, "/")[2:]
	} else {
		result = strings.Split(route, "/")
	}
	return result
}

// match takes the topic string of the published message and does a basic compare to the
// string of the current Route, if they match it returns true
func (r *route) match(topic string) bool {
	return r.topic == topic || routeIncludesTopic(r.topic, topic)
}

type router struct {
	sync.RWMutex
	routes         *list.List
	defaultHandler MessageHandler
	messages       chan *packets.PublishPacket
	logger         *slog.Logger
}

// newRouter returns a new instance of a Router and channel which can be used to tell the Router
// to stop
func newRouter(logger *slog.Logger) *router {
	router := &router{routes: list.New(), messages: make(chan *packets.PublishPacket), logger: logger}
	return router
}

// addRoute takes a topic string and MessageHandler callback. It looks in the current list of
// routes to see if there is already a matching Route. If there is it replaces the current
// callback with the new one. If not it add a new entry to the list of Routes.
func (r *router) addRoute(topic string, callback MessageHandler) {
	r.Lock()
	defer r.Unlock()
	for e := r.routes.Front(); e != nil; e = e.Next() {
		if e.Value.(*route).topic == topic {
			r := e.Value.(*route)
			r.callback = callback
			return
		}
	}
	r.routes.PushBack(&route{topic: topic, callback: callback})
}

// deleteRoute takes a route string, looks for a matching Route in the list of Routes. If
// found it removes the Route from the list.
func (r *router) deleteRoute(topic string) {
	r.Lock()
	defer r.Unlock()
	for e := r.routes.Front(); e != nil; e = e.Next() {
		if e.Value.(*route).topic == topic {
			r.routes.Remove(e)
			return
		}
	}
}

// setDefaultHandler assigns a default callback that will be called if no matching Route
// is found for an incoming Publish.
func (r *router) setDefaultHandler(handler MessageHandler) {
	r.Lock()
	defer r.Unlock()
	r.defaultHandler = handler
}

// matchAndDispatch takes a channel of Message pointers as input and starts a go routine that
// takes messages off the channel, matches them against the internal route list and calls the
// associated callback (or the defaultHandler, if one exists and no other route matched). If
// anything is sent down the stop channel the function will end.
func (r *router) matchAndDispatch(messages <-chan *packets.PublishPacket, order bool, client *client) <-chan *PacketAndToken {
	ackChan := make(chan *PacketAndToken) // Channel returned to caller; closed when goroutine terminates

	// In some cases message acknowledgments may come through after shutdown (connection is down etc). Where this is the
	// case we need to accept any such requests and then ignore them. Note that this is not a perfect solution, if we
	// have reconnected, and the session is still live, then the Ack really should be sent (see Issus #726)
	var ackMutex sync.RWMutex
	sendAckChan := ackChan // This will be set to nil before ackChan is closed
	sendAck := func(ack *PacketAndToken) {
		ackMutex.RLock()
		defer ackMutex.RUnlock()
		if sendAckChan != nil {
			sendAckChan <- ack
		} else {
			r.logger.Debug("matchAndDispatch received acknowledgment after processing stopped (ACK dropped).", slog.String("component", string(ROU)))
		}
	}

	go func() { // Main go routine handling inbound messages
		var handlers []MessageHandler
		for message := range messages {
			// DEBUG.Println(ROU, "matchAndDispatch received message")
			sent := false
			r.RLock()
			var m Message
			if client.options.SecretKey != nil {
				m = messageFromPublish(message, ackChkFunc(sendAck, client.persist, message, client, r.logger))
			} else {
				m = messageFromPublish(message, ackFunc(sendAck, client.persist, message, r.logger))
			}
			for e := r.routes.Front(); e != nil; e = e.Next() {
				if e.Value.(*route).match(message.TopicName) {
					if order {
						handlers = append(handlers, e.Value.(*route).callback)
					} else {
						hd := e.Value.(*route).callback
						go func() {
							hd(client, m)
							if !client.options.AutoAckDisabled {
								m.Ack()
								tracetest.Mark(time.Now().UnixNano(), PubAckSent, client.options.ClientID, uint64(m.MessageID()))
							}
						}()
					}
					sent = true
				}
			}
			if !sent {
				if r.defaultHandler != nil {
					if order {
						handlers = append(handlers, r.defaultHandler)
					} else {
						go func() {
							r.defaultHandler(client, m)
							if !client.options.AutoAckDisabled {
								m.Ack()
								tracetest.Mark(time.Now().UnixNano(), PubAckSent, client.options.ClientID, uint64(m.MessageID()))
							}
						}()
					}
				} else {
					r.logger.Debug("matchAndDispatch received message and no handler was available. Message will NOT be acknowledged.", slog.String("component", string(ROU)))
				}
			}
			r.RUnlock()
			if order {
				for _, handler := range handlers {
					handler(client, m)
					if !client.options.AutoAckDisabled {
						m.Ack()
						tracetest.Mark(time.Now().UnixNano(), PubAckSent, client.options.ClientID, uint64(m.MessageID()))
					}
				}
				handlers = handlers[:0]
			}
			// DEBUG.Println(ROU, "matchAndDispatch handled message")
		}
		ackMutex.Lock()
		sendAckChan = nil
		ackMutex.Unlock()
		close(ackChan) // as sendAckChan is now nil nothing further will be sent on this
		r.logger.Debug("matchAndDispatch exiting", slog.String("component", string(ROU)))
	}()
	return ackChan
}

func checkClocks(publishersMap map[PublicKey]clocksVector, compPublicKey []byte, topic string, clock uint16, asyncClocks bool) bool {
	pk := *new(PublicKey).Uncompress(compPublicKey)
	localClocks, exists := publishersMap[pk]
	//new publisher: download their clocks from the key transparency server
	if !exists {
		log.Println("New Publisher")
		//Initialize a new publisher
		localClocks := make(clocksVector)
		publishersMap[pk] = localClocks
		//asyncClocks downloads clocks for a given publisher the first time it is seen by the client. Should reduce overhead and easily cleanup when a publisher is gone
		//if async mode pull now all clocks
		if asyncClocks {
			log.Println("New publisher (async): fetching clocks")
			resp, err := http.Get(fmt.Sprintf("%s/clocks?pubkey=%s", TTPAddress, base64.StdEncoding.EncodeToString(compPublicKey)))
			if err == nil {
				defer resp.Body.Close()

				serverClocks := make(map[string]uint16)
				if err := json.NewDecoder(resp.Body).Decode(&serverClocks); err == nil {
					for t, latest := range serverClocks {
						localClocks[t] = pack(latest, (1<<clockThreshold)-1)
					}
				} else {
					log.Println("WARNING: Failed to decode clocks response:", err)
				}
			} else {
				log.Println("WARNING: Failed to fetch clocks from localhost:", err)
				log.Println("INFO: server error is treated as new publisher") //TODO: fix this behavior - server MUST respond with a specific code if the publisher is not found
			}
		} else {
			log.Println("New publisher (sync): no server seed")
			// In sync mode a new publisher can only start with 1
			if clock != 1 {
				log.Println("ERROR: Clock from new publisher is inconsistent (not 1)")
				return false
			}
			localClocks[topic] = pack(0, (1<<clockThreshold)-1)
		}
		//First packet - accept
		state := localClocks[topic]
		log.Printf("Initial state: %d, %08b", base(state), mask(state))

		state, _ = Update(state, clock)
		localClocks[topic] = state
		return true
	}

	state := localClocks[topic]
	// log.Printf("Known Publisher Clock: %d, Base: %d, Mask: %08b", clock, base(state), mask(state))
	_ = state
	state, missed := Update(state, clock)
	if missed {
		// log.Printf("ERROR: missed clocks (previous clock=%d, incoming=%d)\n", base(prevState), clock)
		localClocks[topic] = state
		return false
	}
	localClocks[topic] = state
	return true
}

// 			if localClocks[topic] == clock-1 {
// 				localClocks[topic] = clock
// 				//return true
// 			} else if localClocks[topic] < clock-1 {
// 				log.Println("WARNING: Clock from server was behind the new packet. Updating")
// 				localClocks[topic] = clock
// 				//TODO: maybe keep a flag if misaligned at the beginning?
// 				//return true
// 			} else {
// 				log.Println("ERROR: New packet is old (less than the latest from the server). Inconsistent")
// 				return false
// 			}
// 		} else {
// 			log.Println("AsyncClocks disabled")
// 			if clock != 1 {
// 				log.Println("ERROR: Clock from new publisher is inconsistent (not 1)")
// 				return false
// 			}
// 			//initialize with the current clock
// 			localClocks[topic] = clock
// 			log.Println("Clocks: ", localClocks)
// 			//return true
// 		}
// 		publishersMap[pk] = localClocks
// 		log.Println("Updating publisher map: ", publishersMap[pk])
// 		return true
// 	} else {
// 		//publisher already known, check if topic is known
// 		localTopicClock, ok := localClocks[topic]
// 		if !ok {
// 			//new topic for an old publisher
// 			if clock != 1 {
// 				//old publisher, new topic but clock NOT 1 (unexpected)
// 				log.Println("ERROR: Clock from old publisher is inconsistent.")
// 				return false
// 			}
// 			log.Println("Old publisher, new topic, clock 1")
// 			localTopicClock = clock
// 			//return true
// 		} else {
// 			if localTopicClock == clock-1 { //old publisher, old topic, clock is correct
// 				// log.Println("Old publisher, aligned clock is fine")
// 				localTopicClock = clock //update clock for this topic
// 				//return true
// 			} else {
// 				log.Println("Clock from old packet is inconsistent with database")
// 				return false //old publisher, old topic, clock is incorrect
// 			}
// 		}
// 		// log.Println("Updating local clock for topic", topic, "to", localTopicClock)
// 		localClocks[topic] = localTopicClock
// 	}
// 	// log.Println("Updating local clocks to: ", localClocks)
// 	publishersMap[pk] = localClocks
// 	// log.Println("Updating publisher map to: ", publishersMap[pk])
// 	return true
// }
