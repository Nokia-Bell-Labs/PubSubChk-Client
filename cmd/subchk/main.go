package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	_ "net/http/pprof"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/tracetest"
	blst "github.com/supranational/blst/bindings/go"
)

/*
Options:
 [-help]                      Display help
 [-a pub|sub]                 Action pub (publish) or sub (subscribe)
 [-m <message>]               Payload to send
 [-n <number>]                Number of messages to send or receive
 [-q 0|1|2]                   Quality of Service
 [-clean]                     CleanSession (true if -clean is present)
 [-id <clientid>]             ClientID
 [-user <user>]               User
 [-password <password>]       Password
 [-broker <uri>]              Broker URI
 [-topic <topic>]             Topic
 [-store <path>]              Store Directory
*/

var f mqtt.MessageHandler = func(client mqtt.Client, msg mqtt.Message) {

}

func genSecretKey() []byte {
	var ikm [32]byte
	_, err := rand.Read(ikm[:])
	if err != nil {
		log.Fatalf("Failed to generate random IKM: %v", err)
	}
	return blst.KeyGen(ikm[:]).Serialize()
}

func init() {
	go func() {
		log.Println("pprof at http://127.0.0.1:6060/debug/pprof/")
		_ = http.ListenAndServe("127.0.0.1:6060", nil)
	}()
}

func main() {
	// Measure parameters
	out := flag.String("out", "trace", "The trace output file (default trace.bin)")
	chk := flag.Bool("chk", false, "Enable chk (default false)")
	iterations := flag.Int("iterations", 1, "The number of iterations of the test to run (1s sleep between iterations)")
	message := flag.Int("message", 100, "The messages size to publish (in bytes)")
	rate := flag.Int("rate", 1, "The number of messages to publish per-second")
	maxtime := flag.Int("time", 60, "The time in seconds to run the tests (default 60s)")
	// MQTT parameters
	qos := flag.Int("qos", 1, "QoS setting (default 1)")
	action := flag.String("action", "pub", "Action to measure (pub|sub, empty if >1 client to be spawned)")
	epoch := flag.Int("epoch", 10, "The epoch duration in seconds (default 10)") //used for multiack waiting time
	broker := flag.String("broker", "tcp://localhost:1883", "The broker URI. ex: tcp://")
	publishers := flag.Int("publishers", 0, "The number of publishers to simulate (default 1)")
	subscribers := flag.Int("subscribers", 0, "The number of subscribers to simulate (default 1)")
	maxInFlight := flag.Int("maxinflight", 5000, "The maximum number of in-flight messages (default 2000)")
	flag.Parse()
	//runtime that makes this environment similar to bench environment
	runtime.GOMAXPROCS(runtime.NumCPU())
	runtime.GC()
	// debug.SetGCPercent(800)
	// debug.SetGCPercent(-1)
	runtime.LockOSThread()
	debug.SetMemoryLimit(-1)

	if *chk && *qos != 1 {
		fmt.Println("Chk only supported with QoS 1")
		return
	}
	if *action != "pub" && *action != "sub" && (*publishers <= 1 || *subscribers <= 1) {
		fmt.Println("Invalid setting for -action, must be pub or sub, or -publishers/-subscribers must be >1")
		return
	}
	if *action == "pub" && *publishers == 0 {
		*publishers = 1
	}
	if *action == "sub" && *subscribers == 0 {
		*subscribers = 1
	}
	log.Printf("Starting %s, chk is %v\n", *action, *chk)
	log.Printf("\tTrace output file: %s\n", *out)
	log.Printf("\tIterations: %d\n", *iterations)
	log.Printf("\tMessage: %d\n", *message)
	log.Printf("\tRate: %d\n", *rate)
	log.Printf("\tTime: %d\n", *maxtime)
	log.Printf("\tBroker: %s\n", *broker)
	log.Printf("\tQoS: %d\n", *qos)
	log.Printf("\tPublishers to spawn: %d\n", *publishers)
	log.Printf("\tSubscribers to spawn: %d\n", *subscribers)
	log.Printf("\tEpoch: %d\n", *epoch)

	if os.Getenv("TRACE_OUT") != "" {
		*out = os.Getenv("TRACE_OUT")
	}
	if *chk {
		*out = *out + "_chk"
	}
	*out = "cmd/subchk/" + *out + fmt.Sprintf("_%d_%d_%d_%d_%d.bin", *publishers, *subscribers, *message, *rate, *iterations)
	if err := tracetest.StartFile(*out, 100<<20); err != nil {
		log.Fatalf("trace start: %v", err)
	}
	defer tracetest.Stop(*out)

	// mqtt.DEBUG = log.New(os.Stdout, "", 0)
	// mqtt.ERROR = log.New(os.Stdout, "", 0)

	//spawn publishers
	startPublishers := make(chan struct{}) // barrier channel
	var wg sync.WaitGroup
	for i := 0; i < *publishers; i++ {
		log.Println("spawning publisher", i)
		opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID(fmt.Sprintf("p%d", i)).SetBenches(true).SetWriteTimeout(1 * time.Second).SetOrderMatters(false)
		opts.SetDefaultPublishHandler(f)
		opts.SetPingTimeout(1 * time.Second)
		if *chk {
			opts.SetSecretKey(genSecretKey())
		}
		p := mqtt.NewClient(opts)
		if token := p.Connect(); token.Wait() && token.Error() != nil {
			log.Fatalf("Error on Client.Connect(): %v", token.Error())
		}
		cid := opts.ClientID
		wg.Add(1)

		go func(client mqtt.Client, n int, nm int) {
			period := time.Second / time.Duration(*rate)
			end := time.Now().Add(time.Duration(*maxtime) * time.Second)
			next := time.Now()

			sem := make(chan struct{}, *maxInFlight)

			//prepare message before starting the batch
			m := make([]byte, nm)
			for k := range m {
				m[k] = byte('A' + rand.Intn(26))
			}
			defer wg.Done()
			<-startPublishers

			for {
				now := time.Now()
				if now.After(end) {
					tracetest.Mark(time.Now().UnixNano(), 43, cid, 0) //PublishSkipped - shows how many were late
					break
				}
				if now.Before(next) {
					time.Sleep(next.Sub(now))
				} else {
					next = now
				}
				scheduled := next //keeps track of when the message was scheduled
				next = next.Add(period)
				select {
				case sem <- struct{}{}:
					// log.Println("Remaining:", len(sem))
					//got the token, can publish
					ts := time.Now().UnixNano()
					tracetest.Mark(ts, 0, cid, 0) //PublishFired
					go func(msg []byte) {
						defer func() { <-sem }()
						t := client.Publish("pizza/ciao", byte(*qos), false, msg)

						ok := t.WaitTimeout(1 * time.Second) // true = regularly finished before 1s, false = timed out
						if ok {
							if err := t.Error(); err != nil {
								//error, whatever
							} else {
								// count success
							}
						} else {
							tracetest.Mark(time.Now().UnixNano(), 44, cid, 0) //PublishFailedAtBroker
						}
					}(m)
				default:
					// runtime.GC()
					// log.Println("Queuing - ", len(sem))

					//too many pending, drop
					tracetest.Mark(scheduled.UnixNano(), 42, cid, 0) //PublishDropped
				}
			}
		}(p, *rate, *message)

		// log.Println("Waiting for iteration", i, "to complete...")
		// time.Sleep(time.Duration(*maxtime) * time.Second)
		// done <- true
		// log.Println("Iteration", i, "completed")

	}

	//spawn subscribers
	var subs []mqtt.Client
	for i := 0; i < *subscribers; i++ {
		log.Println("spawning subscriber", i)

		opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID(fmt.Sprintf("s%d", i)).SetBenches(true)
		opts.SetDefaultPublishHandler(f)
		opts.SetPingTimeout(1 * time.Second)
		if *chk {
			opts.SetSecretKey(genSecretKey())
		}
		s := mqtt.NewClient(opts)
		if token := s.Connect(); token.Wait() && token.Error() != nil {
			log.Fatalf("Error on Client.Connect(): %v", token.Error())
		}
		if token := s.Subscribe("pizza/ciao", byte(*qos), nil); token.Wait() && token.Error() != nil {
			log.Fatalf("Error on Subscribe(): %v", token.Error())
		}
		subs = append(subs, s)
		//wg.Add(1)
	}

	log.Println("All publishers will start publish in 1s...")
	time.Sleep(1 * time.Second)
	close(startPublishers)
	log.Println("Publishing...")
	wg.Wait()

	time.Sleep(1 * time.Second)
	for _, s := range subs {
		s.Disconnect(250)
	}
	log.Println("Test done.")

	// log.Println("Press Enter to exit...")
	// fmt.Scanln()
}
