package controlplane

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

type fakeFileInfo struct {
	name string
	mode os.FileMode
}

func (f fakeFileInfo) Name() string       { return f.name }
func (f fakeFileInfo) Size() int64        { return 0 }
func (f fakeFileInfo) Mode() os.FileMode  { return f.mode }
func (f fakeFileInfo) ModTime() time.Time { return time.Time{} }
func (f fakeFileInfo) IsDir() bool        { return f.mode.IsDir() }
func (f fakeFileInfo) Sys() any           { return nil }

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

func TestPrepareControlSocketReclaimsStaleAndProtectsLiveOrRegularFile(t *testing.T) {
	errRefused := errors.New("connection refused")
	errPerm := errors.New("permission denied")

	t.Run("stale_unix_socket_removed_on_conn_refused", func(t *testing.T) {
		removed := false
		err := prepareControlSocket(
			"/run/crawler/control.sock",
			func(string) (os.FileInfo, error) { return fakeFileInfo{name: "control.sock", mode: os.ModeSocket | 0o600}, nil },
			func(string, time.Duration) (net.Conn, error) { return nil, errRefused },
			func(e error) bool { return errors.Is(e, errRefused) },
			func(string) error { removed = true; return nil },
		)
		if err != nil || !removed {
			t.Fatalf("stale socket was not reclaimed: err=%v removed=%v", err, removed)
		}
	})

	t.Run("live_unix_socket_stays_occupied_and_unremoved", func(t *testing.T) {
		removed := false
		c1, c2 := net.Pipe()
		defer c2.Close()
		err := prepareControlSocket(
			"/run/crawler/control.sock",
			func(string) (os.FileInfo, error) { return fakeFileInfo{name: "control.sock", mode: os.ModeSocket | 0o600}, nil },
			func(string, time.Duration) (net.Conn, error) { return c1, nil },
			func(error) bool { return false },
			func(string) error { removed = true; return nil },
		)
		if err == nil || err.Error() != "CONTROL_LOCAL_SOCKET_OCCUPIED" || removed {
			t.Fatalf("live socket must remain occupied: err=%v removed=%v", err, removed)
		}
	})

	t.Run("non_refused_dial_error_fails_closed_without_removal", func(t *testing.T) {
		removed := false
		err := prepareControlSocket(
			"/run/crawler/control.sock",
			func(string) (os.FileInfo, error) { return fakeFileInfo{name: "control.sock", mode: os.ModeSocket | 0o600}, nil },
			func(string, time.Duration) (net.Conn, error) { return nil, errPerm },
			func(e error) bool { return errors.Is(e, errRefused) },
			func(string) error { removed = true; return nil },
		)
		if err == nil || err.Error() != "CONTROL_LOCAL_SOCKET_OCCUPIED" || removed {
			t.Fatalf("non-refused probe error must fail closed: err=%v removed=%v", err, removed)
		}
	})

	t.Run("regular_file_never_unlinked", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "not-a-socket")
		if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		removed := false
		err := prepareControlSocket(
			path,
			os.Lstat,
			func(string, time.Duration) (net.Conn, error) { return nil, errRefused },
			func(error) bool { return true },
			func(string) error { removed = true; return os.Remove(path) },
		)
		if err == nil || err.Error() != "CONTROL_LOCAL_SOCKET_OCCUPIED" || removed {
			t.Fatalf("regular file must never be removed: err=%v removed=%v", err, removed)
		}
		if _, statErr := os.Stat(path); statErr != nil {
			t.Fatalf("regular file disappeared: %v", statErr)
		}
	})

	if runtime.GOOS == "linux" {
		t.Run("linux_local_server_reclaims_real_stale_socket_and_rejects_live", func(t *testing.T) {
			svc, err := New(&fakeBackend{})
			if err != nil {
				t.Fatal(err)
			}
			sock := filepath.Join(t.TempDir(), "control.sock")
			// Create a real Unix listener and leave a stale socket inode behind.
			rawLn, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			if ul, ok := rawLn.(*net.UnixListener); ok {
				ul.SetUnlinkOnClose(false)
			}
			_ = rawLn.Close()

			srv, err := NewLocalServer(svc, sock, OperatorPolicy{})
			if err != nil {
				t.Fatal(err)
			}
			if err := srv.Start(); err != nil {
				t.Fatalf("Start failed to reclaim stale unix socket: %v", err)
			}
			defer srv.Close()

			// A second server targeting the live socket must still be refused.
			srv2, err := NewLocalServer(svc, sock, OperatorPolicy{})
			if err != nil {
				t.Fatal(err)
			}
			if err := srv2.Start(); err == nil || err.Error() != "CONTROL_LOCAL_SOCKET_OCCUPIED" {
				t.Fatalf("live unix socket accepted second server: %v", err)
			}
		})
	}
}
