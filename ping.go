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
	"errors"
	"io"
	"log"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

// keepalive - Send ping when connection unused for set period
// connection passed in to avoid race condition on shutdown
func keepalive(c *client, conn io.Writer) {
	defer c.workers.Done()
	c.logger.Debug("keepalive starting", slog.String("component", string(PNG)))
	var checkInterval time.Duration
	var pingSent time.Time

	if c.options.KeepAlive > 10 {
		checkInterval = 5 * time.Second
	} else {
		checkInterval = time.Duration(c.options.KeepAlive) * time.Second / 4
	}

	intervalTicker := time.NewTicker(checkInterval)
	defer intervalTicker.Stop()

	for {
		select {
		case <-c.stop:
			c.logger.Debug("keepalive stopped", slog.String("component", string(PNG)))
			return
		case <-intervalTicker.C:
			lastSent := c.lastSent.Load().(time.Time)
			lastReceived := c.lastReceived.Load().(time.Time)

			c.logger.Debug("ping check", slog.Float64("secondsSinceLastSent", time.Since(lastSent).Seconds()), slog.String("component", string(PNG)))
			if time.Since(lastSent) >= time.Duration(c.options.KeepAlive*int64(time.Second)) || time.Since(lastReceived) >= time.Duration(c.options.KeepAlive*int64(time.Second)) {
				if atomic.LoadInt32(&c.pingOutstanding) == 0 {
					c.logger.Debug("keepalive sending ping", slog.String("component", string(PNG)))
					ping := packets.NewControlPacket(packets.Pingreq).(*packets.PingreqPacket)
					// We don't want to wait behind large messages being sent, the `Write` call
					// will block until it is able to send the packet.
					atomic.StoreInt32(&c.pingOutstanding, 1)
					if err := ping.Write(conn); err != nil {
						c.logger.Error(err.Error(), slog.String("component", string(PNG)))
					}
					c.lastSent.Store(time.Now())
					pingSent = time.Now()
				}
			}
			if atomic.LoadInt32(&c.pingOutstanding) > 0 && time.Since(pingSent) >= c.options.PingTimeout {
				c.logger.Warn("pingresp not received, disconnecting", slog.String("component", string(PNG)))
				c.internalConnLost(errors.New("pingresp not received, disconnecting")) // no harm in calling this if the connection is already down (or shutdown is in progress)
				return
			}
		}
	}
}

func membershipcheck(c *client, conn io.Writer) {
	defer c.workers.Done()
	// log.Println("MembershipCheck worker started")
	DEBUG.Println(PNG, "membership check starting")
	checkInterval := c.options.MembershipChkInterval
	timeout := checkInterval * 4
	//var reqSent time.Time

	intervalTicker := time.NewTicker(checkInterval)
	defer intervalTicker.Stop()

	for {
		select {
		case <-c.stop:
			DEBUG.Println(PNG, "membership check stopped")
			return
		case <-intervalTicker.C:
			log.Println("Checking membership")
			if time.Since(c.lastLookupSent.Load().(time.Time)) >= time.Duration(timeout) || time.Since(c.lastLookupReceived.Load().(time.Time)) >= time.Duration(timeout) {
				if atomic.LoadInt32(&c.membershipcheckOutstanding) == 0 {
					DEBUG.Println(PNG, "membership check sending")
					ping := packets.NewControlPacket(packets.Pingreq).(*packets.PingreqPacket)
					ping.Qos = 1 // Use Qos field to indicate membership check
					atomic.StoreInt32(&c.membershipcheckOutstanding, 1)
					if err := ping.Write(conn); err != nil {
						ERROR.Println(PNG, err)
					}
				}
				c.lastSent.Store(time.Now())
			}
		}
		if atomic.LoadInt32(&c.membershipcheckOutstanding) > 0 { //&& time.Since(reqSent) >= c.options.PingTimeout {
			log.Println("Still waiting for membership proof") //PubSubChk - comment when implementation is done
			// CRITICAL.Println(PNG, "membership proof not received, disconnecting")
			// c.internalConnLost(errors.New("membership proof not received, disconnecting")) // no harm in calling this if the connection is already down (or shutdown is in progress)
			return
		}
	}
}
