package auth

import (
	"testing"
	"time"
)

func TestIssueAndParseAccessToken(t *testing.T) {
	manager := NewManager("test-secret")
	token, err := manager.Issue(123, "access", time.Minute)
	if err != nil {
		t.Fatalf("Issue() error = %v", err)
	}
	claims, err := manager.Parse(token)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if claims.UserID != 123 || claims.Type != "access" {
		t.Fatalf("claims = %+v", claims)
	}
}

func TestParseRejectsExpiredToken(t *testing.T) {
	manager := NewManager("test-secret")
	token, err := manager.Issue(123, "access", -time.Minute)
	if err != nil {
		t.Fatalf("Issue() error = %v", err)
	}
	if _, err := manager.Parse(token); err == nil {
		t.Fatal("expired token should be rejected")
	}
}

func TestParseRejectsTamperedToken(t *testing.T) {
	manager := NewManager("test-secret")
	token, err := manager.Issue(123, "access", time.Minute)
	if err != nil {
		t.Fatalf("Issue() error = %v", err)
	}
	if _, err := manager.Parse(token + "x"); err == nil {
		t.Fatal("tampered token should be rejected")
	}
}
