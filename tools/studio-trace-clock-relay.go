//go:build ignore

package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

func main() {
	if len(os.Args) != 3 {
		panic("usage: relay listen destination")
	}
	listener, err := net.Listen("tcp", os.Args[1])
	if err != nil {
		panic(err)
	}
	defer listener.Close()
	limit := make(chan struct{}, 32)
	for {
		source, err := listener.Accept()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return
		}
		select {
		case limit <- struct{}{}:
			go func() {
				defer func() { <-limit }()
				defer source.Close()
				destination, err := net.DialTimeout("tcp", os.Args[2], 2*time.Second)
				if err != nil {
					return
				}
				defer destination.Close()
				finished := make(chan struct{})
				go func() {
					io.Copy(destination, source)
					destination.(*net.TCPConn).CloseWrite()
					close(finished)
				}()
				io.Copy(source, destination)
				source.Close()
				<-finished
			}()
		default:
			source.Close()
		}
	}
}
