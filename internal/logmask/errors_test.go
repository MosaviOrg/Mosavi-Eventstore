package logmask

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"
)

func TestErrorRemovesAddressesAndURLs(t *testing.T) {
	op := fmt.Errorf("query: %w", &net.OpError{Op: "dial", Net: "tcp",
		Addr: &net.TCPAddr{IP: net.ParseIP("198.51.100.7"), Port: 5432}, Err: errors.New("connect: connection refused")})
	if got := Error(op); strings.Contains(got, "198.51.100.7") || !strings.Contains(got, "connection refused") {
		t.Fatalf("Error(op) = %q", got)
	}
	ue := &url.Error{Op: "Get", URL: "https://user:secret@search.example.com:9200/idx?x=1", Err: errors.New("timeout")}
	if got := Error(ue); strings.Contains(got, "secret") || !strings.Contains(got, "https://search.example.com:9200") {
		t.Fatalf("Error(url) = %q", got)
	}
	de := &net.DNSError{Err: "no such host", Name: "db", Server: "203.0.113.53:53"}
	if got := Error(de); strings.Contains(got, "203.0.113.53") {
		t.Fatalf("Error(dns) = %q", got)
	}
	var nilAddr *net.TCPAddr
	if got := Error(&net.OpError{Op: "read", Net: "tcp", Addr: nilAddr, Err: errors.New("i/o timeout")}); !strings.Contains(got, "i/o timeout") {
		t.Fatalf("Error(nil addr) = %q", got)
	}
	if Error(nil) != "" || Error(errors.New("plain")) != "plain" {
		t.Fatal("plain errors must pass unchanged")
	}
}

func TestErrorCleansURLsInText(t *testing.T) {
	err := errors.New(`connect "postgres://relay:SECRET1@db.example.com:5432/relay?sslmode=require": refused; see https://h.example.com/p?t=SECRET2.`)
	got := Error(err)
	if strings.Contains(got, "SECRET") {
		t.Fatalf("secret left in %q", got)
	}
	if got != `connect "postgres://db.example.com:5432": refused; see https://h.example.com.` {
		t.Fatalf("got %q", got)
	}
}
