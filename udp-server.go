package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"time"
)

const (
	expectedBytes = 24     // Expected length of received message
	doneMsg       = "STOP" // Expected stop message
	maxMessages   = 1e6    // Max allowed messages before stopping
)

type Profiledata struct {
	Totaltime   string        `json:"totaltime"`
	MaxTime     time.Duration `json:"maxtime"`
	MinTime     time.Duration `json:"mintime"`
	AverageTime string        `json:"averagetime"`
	NMessages   uint          `json:"messages"`
	NErrors     uint          `json:"errors"`
}

func main() {
	args := os.Args[1:]

	if len(args) < 1 {
		log.Fatal("Usage udp-server <port>")
	}

	port := ":" + args[0]
	srvaddr, err := net.ResolveUDPAddr("udp4", port)
	if err != nil {
		log.Fatal("Error when binding address: ", err)
	}

	fmt.Println("Listening on: ", srvaddr.String())

	conn, err := net.ListenUDP("udp4", srvaddr)
	if err != nil {
		log.Fatal("Could not listen to port: ", err)
	}

	defer conn.Close()

	// Create result channel
	c := make(chan *Profiledata, 1)

	// Worker
	go func() {
		buffer := make([]byte, 1024)
		var nErrors uint = 0
		var nMessages uint = 0
		started := false

		// Start ok, start benchmark
		var startTime time.Time
		timeout := 60 * time.Second
		fmt.Printf("Waiting for first message for %v s\n", timeout.Seconds())

		// Do the work
		for {
			conn.SetReadDeadline(time.Now().Add(timeout))
			n, addr, err := conn.ReadFromUDP(buffer)
			// Handle errors
			if err != nil {
				// Timeout
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					if !started {
						log.Printf("Timeout while waiting for first message")
						close(c)
						return
					}

					c <- &Profiledata{
						Totaltime: time.Since(startTime).String(),
						MaxTime:   0,
						MinTime:   0,
						NMessages: nMessages,
						NErrors:   nErrors,
					}
					return
				}

				// Other errors
				nErrors++
				continue
			}

			switch {
			case !started:
				fmt.Println("Got first message, start profiling...")
				timeout = 5 * time.Second // New timeout when profiling
				nMessages++
				startTime = time.Now() // Start measuring
				started = true

			case n == expectedBytes:
				nMessages++

			case string(buffer[:n]) == doneMsg ||
				nMessages >= maxMessages:
				totalTime := time.Since(startTime)
				avg := float64(totalTime.Microseconds()) / float64(nMessages) / 1e3
				c <- &Profiledata{
					Totaltime:   totalTime.String(),
					MaxTime:     0,
					MinTime:     0,
					AverageTime: fmt.Sprintf("%0.4f ms", avg),
					NMessages:   nMessages,
					NErrors:     nErrors,
				}
				conn.WriteToUDP([]byte("OK"), addr)
				return

			default:
				nErrors++
			}
		}
	}()

	res, ok := <-c
	if !ok || res == nil {
		fmt.Println("No data received before timeout")
		return
	}

	fmt.Println("Test done")
	resJSON, err := json.MarshalIndent(res, "", " ") // Pretty
	if err != nil {
		log.Fatal("Could not decode results: ", err)
	}
	fmt.Println(string(resJSON))

	fmt.Println("Bye!")
}
