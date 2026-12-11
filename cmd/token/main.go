package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/lsafjasf/20261212/internal/routing"
)

func main() {
	tenant := flag.String("tenant", "", "tenant id")
	principal := flag.String("principal", "", "principal id")
	session := flag.String("session", "", "session id")
	ttl := flag.Duration("ttl", time.Hour, "token lifetime")
	flag.Parse()

	secret := os.Getenv("AUTHROUTE_SIGNING_KEY")
	codec, err := routing.NewTokenCodec([]byte(secret))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	now := time.Now()
	token, err := codec.Sign(routing.TokenClaims{
		TenantID:    routing.TenantID(*tenant),
		PrincipalID: routing.PrincipalID(*principal),
		SessionID:   routing.SessionID(*session),
		IssuedAt:    now.Unix(),
		ExpiresAt:   now.Add(*ttl).Unix(),
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(token)
}
