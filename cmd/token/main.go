package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/harshk/taskqueue/internal/auth"
)

func main() {
	subject := flag.String("subject", "developer", "JWT subject")
	ttl := flag.Duration("ttl", 24*time.Hour, "token lifetime (for example 12h)")
	flag.Parse()
	secret := []byte(os.Getenv("JWT_SECRET"))
	token, err := auth.Sign(secret, *subject, *ttl)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(token)
}
