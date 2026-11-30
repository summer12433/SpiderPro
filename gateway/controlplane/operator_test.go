package controlplane

import (
	"runtime"
	"testing"
)

func TestValidateOperatorPrincipalRejectsForgedIdentity(t *testing.T) {
	for _, principal := range []OperatorPrincipal{
		{ID: "uid:1001", Role: OperatorRole, UID: 1002},
		{ID: "uid:1001", Role: "root", UID: 1001},
		{ID: "current-user", Role: OperatorRole, UID: 1001},
	} {
		if err := ValidateOperatorPrincipal(principal); err == nil {
			t.Fatalf("forged principal accepted: %+v", principal)
		}
	}
}

func TestNewLocalServerIsLinuxOnlyAndRequiresAbsoluteSocket(t *testing.T) {
	service, err := New(&fakeBackend{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewLocalServer(service, "relative.sock", OperatorPolicy{}); err == nil {
		t.Fatal("relative control socket accepted")
	}
	server, err := NewLocalServer(service, "/tmp/crawler-platform-control.sock", OperatorPolicy{})
	if runtime.GOOS == "linux" {
		if err != nil || server == nil {
			t.Fatalf("linux local server rejected: server=%v err=%v", server, err)
		}
	} else if err == nil {
		t.Fatal("non-linux local server accepted")
	}
}
