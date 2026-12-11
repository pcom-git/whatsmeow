package whatsmeow

import (
	"errors"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func TestEmptyBusinessProfileIsNotSupported(t *testing.T) {
	client := &Client{}
	_, err := client.parseBusinessProfile(&waBinary.Node{Tag: "business_profile"})
	if !errors.Is(err, ErrBusinessProfileNotFound) {
		t.Fatalf("expected absent profile, got %v", err)
	}
}

func TestMalformedBusinessProfileRemainsAnError(t *testing.T) {
	client := &Client{}
	node := &waBinary.Node{Tag: "business_profile", Content: []waBinary.Node{{Tag: "profile"}}}
	_, err := client.parseBusinessProfile(node)
	if err == nil || errors.Is(err, ErrBusinessProfileNotFound) {
		t.Fatalf("malformed profile must retain its parsing error, got %v", err)
	}
}
