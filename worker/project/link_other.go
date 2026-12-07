//go:build !windows

package project

import (
	"errors"
	"os"
	"syscall"
)

// rejectLinkFor refuses symlinks on unix. There is no separate reparse
// attribute outside Windows.
func rejectLinkFor(op, p string, fi os.FileInfo) error {
	if fi.Mode()&os.ModeSymlink != 0 {
		return fail(op, ErrSymlink, p, errors.New("path is a symbolic link"))
	}
	if fi.Mode()&(os.ModeDevice|os.ModeCharDevice|os.ModeNamedPipe|os.ModeSocket) != 0 {
		return fail(op, ErrEntryType, p, errors.New("path is a device, FIFO or socket"))
	}
	return nil
}

// requirePrivateDir enforces that the directory is not accessible to group or
// other: mode bits 0o077 must be clear. The directory must be owned by the
// effective user running the publisher.
func requirePrivateDir(op, p string, fi os.FileInfo) error {
	mode := fi.Mode().Perm()
	if mode&0o077 != 0 {
		return failf(op, ErrRootPrivate, p, "directory mode %o grants group or other access", int(mode))
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fail(op, ErrRootPrivate, p, errors.New("platform stat information unavailable"))
	}
	if int(st.Uid) != os.Geteuid() {
		return fail(op, ErrRootPrivate, p, errors.New("directory is not owned by the effective user"))
	}
	return nil
}

func mkdirPrivate(p string) error { return os.Mkdir(p, 0o700) }

func writeFilePrivate(p string, data []byte) error {
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
