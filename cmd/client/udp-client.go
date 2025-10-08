// Package services Server/Client services
package services

import (
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"time"
)

func UDPClient() {
	args := os.Args[1:]

	if len(args) < 4 {
		log.Fatal("Usage: udpclient <ip> <port> <hz> <s>")
	}

	// Check input
	hz, err := strconv.ParseUint(args[2], 10, 0)
	if err != nil {
		log.Fatalf("Error when converting hz argument [%s] : %s\n", args[2], err)
	}

	pTime, err := strconv.ParseUint(args[3], 10, 0)
	if err != nil {
		log.Fatalf("Error when converting profile time argument [%s] : %s\n", args[3], err)
	}

	// Connect
	fmt.Printf("Attempting connect to server at %s:%s\n", args[0], args[1])

	srvaddr := fmt.Sprintf("%s:%s", string(args[0]), string(args[1]))
	addr, err := net.ResolveUDPAddr("udp4", srvaddr)
	if err != nil {
		log.Fatalf("Could not find server at %s : %s\n", srvaddr, err)
	}

	fmt.Printf("Found server, attemtping connect...\n")
	conn, err := net.DialUDP("udp4", nil, addr)
	if err != nil {
		log.Fatal("Could not connect!")
	}
	fmt.Println("Connected to ", conn.RemoteAddr().String())
	defer conn.Close()

	// Do the profiling
	period := time.Second / time.Duration(hz)
	fmt.Printf("Profiling at %v Hz (%v) for %v s\n", hz, period, pTime)

	ticker := time.NewTicker(period)

	defer ticker.Stop()

	endTime := time.Now().Add(time.Duration(pTime) * time.Second)

	nMessage := 0
	buffer := make([]byte, 24)
	for range ticker.C {
		// Profilng done
		if time.Now().After(endTime) {
			_, err := conn.Write([]byte("STOP"))
			if err != nil {
				log.Fatal("Error when sending err msg: ", err)
			}

			break
		}

		// Wait for response
		/*
								rcvBuffer := make([]byte, 64)
								conn.SetReadDeadline(time.Now().Add(time.Second * 5))
								n, err := conn.Read(rcvBuffer)
								if err != nil {
									log.Print("Did not get response in time!")
								} else {
									response := string(rcvBuffer[:n])
									if response != "OK" {
										log.Print("Did not get correct response after profiling: ", response)
									}
								}
			}
		*/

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
