package main

import (
	"flag"
	"log"

	"churro/internal/relay"
)

func main() {
	addr := flag.String("addr", ":9009", "listen host:port")
	flag.Parse()

	srv := relay.NewServer()
	if err := srv.ListenAndServe(*addr); err != nil {
		log.Fatal(err)
	}
}