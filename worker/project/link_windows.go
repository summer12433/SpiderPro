//go:build windows

package project

import (
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

const fileAttributeReparsePoint = 0x00000400

// writeAccessMask is the set of DACL grants that would let a principal
// create, replace, delete or re-permission content under a directory.
const writeAccessMask = windows.DELETE | windows.WRITE_DAC | windows.WRITE_OWNER |
	windows.GENERIC_ALL | windows.GENERIC_WRITE |
	windows.FILE_WRITE_DATA | windows.FILE_APPEND_DATA |
	windows.FILE_WRITE_EA | windows.FILE_WRITE_ATTRIBUTES

// rejectLinkFor refuses symbolic links and every other Windows reparse point
// (junctions, mount points, aliases) which Lstat alone cannot tell from a
// real directory.
func rejectLinkFor(op, p string, fi os.FileInfo) error {
	attrs, err := fileAttributes(p)
	if err != nil {
		return wrapFS(op, p, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fail(op, ErrSymlink, p, errors.New("path is a symbolic link"))
	}
	if attrs&fileAttributeReparsePoint != 0 {
		return fail(op, ErrReparse, p, errors.New("path is a reparse point (symlink, junction or mount point)"))
	}
	return nil
}

func fileAttributes(p string) (uint32, error) {
	ptr, err := windows.UTF16PtrFromString(p)
	if err != nil {
		return 0, err
	}
	var data windows.Win32FileAttributeData
	if err := windows.GetFileAttributesEx(ptr, windows.GetFileExInfoStandard, (*byte)(unsafe.Pointer(&data))); err != nil {
		return 0, err
	}
	return data.FileAttributes, nil
}

// requirePrivateDir inspects the NTFS DACL of a directory. Every ACE that
// grants write access must belong to the owner, the effective user, or the
// well-known LocalSystem / Built-in Administrators SIDs. Everyone, Users,
// Authenticated Users or any other principal fails the privacy test, whether
// the grant is explicit or inherited. NULL and empty DACLs are refused.
func requirePrivateDir(op, p string, _ os.FileInfo) error {
	sd, err := windows.GetNamedSecurityInfo(p, windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return &Error{Op: op, Code: ErrRootPrivate, Path: p, Inner: err}
	}
	owner, _, err := sd.Owner()
	if err != nil {
		return &Error{Op: op, Code: ErrRootPrivate, Path: p, Inner: err}
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return &Error{Op: op, Code: ErrRootPrivate, Path: p, Inner: err}
	}
	if dacl == nil {
		return fail(op, ErrRootPrivate, p, errors.New("directory has a NULL DACL (full access for everyone)"))
	}
	if dacl.AceCount == 0 {
		return fail(op, ErrRootPrivate, p, errors.New("directory DACL is empty"))
	}
	allow, err := allowedWriteSIDs(owner)
	if err != nil {
		return &Error{Op: op, Code: ErrRootPrivate, Path: p, Inner: err}
	}
	for idx := uint32(0); idx < uint32(dacl.AceCount); idx++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(dacl, idx, &ace); err != nil {
			return &Error{Op: op, Code: ErrRootPrivate, Path: p, Inner: err}
		}
		if ace == nil {
			return fail(op, ErrRootPrivate, p, errors.New("malformed DACL entry"))
		}
		if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
			continue
		}
		if uint32(ace.Mask)&writeAccessMask == 0 {
			continue
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
		if !allow.contains(sid) {
			return failf(op, ErrRootPrivate, p, "directory DACL grants write access to %s", sidString(sid))
		}
	}
	return nil
}

type sidSet struct{ sids []*windows.SID }

func (s *sidSet) add(sid *windows.SID) {
	if sid != nil {
		s.sids = append(s.sids, sid)
	}
}

func (s *sidSet) contains(sid *windows.SID) bool {
	if sid.IsWellKnown(windows.WinLocalSystemSid) || sid.IsWellKnown(windows.WinBuiltinAdministratorsSid) {
		return true
	}
	for _, cand := range s.sids {
		if sid.Equals(cand) {
			return true
		}
	}
	return false
}

func sidString(sid *windows.SID) string {
	if s := sid.String(); s != "" {
		return s
	}
	return "<unresolved-sid>"
}

func allowedWriteSIDs(owner *windows.SID) (*sidSet, error) {
	set := &sidSet{}
	set.add(owner)
	token, err := windows.OpenCurrentProcessToken()
	if err != nil {
		return nil, err
	}
	defer token.Close()
	user, err := token.GetTokenUser()
	if err != nil {
		return nil, err
	}
	set.add(user.User.Sid)
	return set, nil
}

// mkdirPrivate creates a directory. The DACL inherits from the audited
// private parent; requirePrivateDir re-verifies the result right after.
func mkdirPrivate(p string) error { return os.Mkdir(p, 0o700) }

func writeFilePrivate(p string, data []byte) error {
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}
