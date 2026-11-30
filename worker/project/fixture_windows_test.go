//go:build windows

package project

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/windows"
)

// fixtureTestsRoot is the absolute, resolved root under code/.cache where every
// acceptance fixture lives. secureFixtureRoot refuses to touch any path that is
// not strictly inside it so we never change ACLs on other people's trees.
var fixtureTestsRoot = func() string {
	root, err := filepath.Abs("../../.cache/s3-project-tests")
	if err != nil {
		panic(err)
	}
	return root
}()

// insideFixtureRoot reports whether path is strictly below fixtureTestsRoot on
// the resolved absolute path, using a case-insensitive comparison because NTFS
// paths are case-insensitive.
func insideFixtureRoot(path string) bool {
	abs, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	r := strings.TrimSuffix(fixtureTestsRoot, string(filepath.Separator))
	if strings.EqualFold(abs, r) {
		return false
	}
	return strings.EqualFold(abs[:len(r)+1], r+string(filepath.Separator))
}

// secureFixtureRoot applies a protected DACL granting full access only to the
// current user, SYSTEM and Built-in Administrators, and stripping inheritance.
// A freshly created temp root otherwise inherits "Authenticated Users:(OI)(CI)W"
// which the library must (and does) reject; this helper scopes the fix strictly
// to our owned fixture path and touches nothing else.
func secureFixtureRoot(t *testing.T, root string) {
	t.Helper()
	if !insideFixtureRoot(root) {
		t.Fatalf("refusing to set ACL outside owned fixture root: %s", root)
	}
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatalf("token user: %v", err)
	}
	sddl := "D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;" + user.User.Sid.String() + ")"
	sd, err := windows.SecurityDescriptorFromString(sddl)
	if err != nil {
		t.Fatalf("security descriptor: %v", err)
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		t.Fatalf("dacl: %v", err)
	}
	if err := windows.SetNamedSecurityInfo(root, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil); err != nil {
		t.Fatalf("set protected dacl: %v", err)
	}
}

// makeSymlinkDir creates a directory symlink under parent, or skips when the
// process lacks the privilege (standard, non-developer-mode Windows).
func makeSymlinkDir(t *testing.T, parent, name, target string) string {
	t.Helper()
	link := filepath.Join(parent, name)
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink privilege unavailable on this host: %v", err)
	}
	return link
}

// 13 (windows-only) a freshly created temp root inherits the parent ACL, which
// on typical Windows dev boxes grants Authenticated Users / Users write access.
// The library's private-directory audit must refuse to publish into it with
// ErrRootPrivate rather than silently writing into a world-writable tree.
func TestUnsecureInheritedRootRejected(t *testing.T) {
	// Deliberately do NOT call secureFixtureRoot: keep the inherited DACL.
	raw := newDir(t)
	archive, sha := writeZip(t,
		zipEntry{Name: "a.txt", Content: []byte("x")})
	_, err := Publish(context.Background(), raw, archive, sha)
	if err == nil {
		t.Fatal("Publish accepted a root that inherits non-private write ACL")
	}
	if code := CodeOf(err); code != ErrRootPrivate && code != ErrFileSystem {
		t.Fatalf("expected ErrRootPrivate for inherited-writable root, got %q (%v)", code, err)
	}
}
