// Package services Server/Client services
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"time"
)

const (
	networktype = "udp4"
)

func main() {
	var hz, pTime, port, msgsize uint
	var ipaddr string
	flag.StringVar(&ipaddr, "a", "127.0.0.1", "Receiver address")
	flag.UintVar(&port, "p", 8080, "Receiver port")
	flag.UintVar(&hz, "f", 100, "Send frequency [Hz]")
	flag.UintVar(&pTime, "t", 10, "Time to run test for [s]")
	flag.UintVar(&msgsize, "s", 24, "Number of bytes to send")
	flag.Parse()

	// Connect
	fulladdr := fmt.Sprintf("%s:%d", ipaddr, port)
	fmt.Println("Server at ", fulladdr)

	addr, err := net.ResolveUDPAddr(networktype, fulladdr)
	if err != nil {
		log.Fatal("Resolve addr error: ", err)
	}

	fmt.Printf("Success, connecting...")
	conn, err := net.DialUDP(networktype, nil, addr)
	if err != nil {
		log.Fatal("Could not connect!")
	}
	fmt.Println("Connected successful at ", conn.RemoteAddr().String())

	defer conn.Close()

	// Do the profiling
	period := time.Second / time.Duration(hz) // Calculate period
	fmt.Printf("Profiling at %v Hz (%v) for %v s\n", hz, period, pTime)

	ticker := time.NewTicker(period)

	defer ticker.Stop()

	endTime := time.Now().Add(time.Duration(pTime) * time.Second)

	nMessage := 0
	buffer := make([]byte, msgsize)
	for range ticker.C {
		// Profilng done
		if time.Now().After(endTime) {
			_, err := conn.Write([]byte("STOP"))
			if err != nil {
				log.Fatal("Error when sending err msg: ", err)
			}

			break
		}

		conn.SetWriteDeadline(time.Now().Add(time.Second * 10))
		_, err := conn.Write(buffer)
		nMessage++
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				log.Fatal("Timeout, stopping...")
			} else {
				log.Print("Err N: ", nMessage)
			}
		}
	}

	fmt.Println("Profiling done, Bye!")
}
