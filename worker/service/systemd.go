package service

import (
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Unit is the name of a systemd service unit file.
const UnitSuffix = ".service"

// Unit identity/ownership limits. They exist so a rendered unit can never point
// outside the controlled installation root.
const (
	MinUID         = 1000
	MaxUID         = 65534
	MinGID         = 1
	MaxGID         = 65534
	MaxUnitPathLen = 4096
)

// Unit errors. They carry no secret material.
var (
	ErrUnitNameRequired        = errors.New("unit name is required")
	ErrUnitNameReserved        = errors.New("unit name is reserved")
	ErrUnitBinaryRequired      = errors.New("worker binary path is required")
	ErrUnitBinaryNotAbsolute   = errors.New("worker binary path must be absolute")
	ErrUnitConfigRequired      = errors.New("worker config path is required")
	ErrUnitConfigNotAbsolute   = errors.New("worker config path must be absolute")
	ErrUnitConfigOutsideRoot   = errors.New("worker config must live under the installation root")
	ErrUnitBinaryOutsideRoot   = errors.New("worker binary must live under the installation root")
	ErrUnitRootRequired        = errors.New("installation root is required")
	ErrUnitRootNotAbsolute     = errors.New("installation root must be absolute")
	ErrUnitUserRequired        = errors.New("service user is required")
	ErrUnitGroupRequired       = errors.New("service group is required")
	ErrUnitUIDOutOfRange       = errors.New("service uid is outside the allowed range")
	ErrUnitGIDOutOfRange       = errors.New("service gid is outside the allowed range")
	ErrUnitStopTimeoutBound    = errors.New("unit stop timeout exceeds the allowed maximum")
	ErrUnitExtraNotAllowed     = errors.New("unit extra settings are not allowed")
	ErrUnitStopTimeoutNegative = errors.New("unit stop timeout must not be negative")
	ErrUnitValueUnsafe         = errors.New("unit value contains characters systemd would reinterpret")
	ErrUnitUnresolved          = errors.New("unit template value is unresolved")
)

// MaxDescriptionLength bounds the single-line unit description.
const MaxDescriptionLength = 512

// unsafeValueChars are characters that let a value escape the directive it is
// written into: a unit specifier, a quoting/escape boundary, or a command
// separator. Anything containing them is rejected instead of escaped, because
// systemd's own quoting rules differ per directive and a renderer must not rely
// on remembering them all.
const unsafeValueChars = `%"'` + "`" + `$;|&<>\`

// validateUnitValue rejects control characters and every character that could
// make systemd reinterpret the value. maxLen bounds the field.
func validateUnitValue(kind, v string, maxLen int) error {
	if v == "" {
		return fmt.Errorf("%w: %s is required", ErrUnitValueUnsafe, kind)
	}
	if len(v) > maxLen {
		return fmt.Errorf("%w: %s is too long", ErrUnitValueUnsafe, kind)
	}
	for _, r := range v {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: %s has a control character", ErrUnitValueUnsafe, kind)
		}
	}
	if strings.ContainsAny(v, unsafeValueChars) {
		return fmt.Errorf("%w: %s has an unsafe character", ErrUnitValueUnsafe, kind)
	}
	return nil
}

// validateUnitPath is the strict form used for every path systemd will act on.
// A path must carry no whitespace at all: that removes the only reason the
// renderer would need quoting, so WorkingDirectory, ReadWritePaths, and ExecStart
// are always emitted as one bare, unambiguous token.
func validateUnitPath(kind, v string) error {
	if err := validateUnitValue(kind, v, MaxUnitPathLen); err != nil {
		return err
	}
	if strings.ContainsAny(v, " \t\v\f\r") {
		return fmt.Errorf("%w: %s must not contain whitespace", ErrUnitValueUnsafe, kind)
	}
	return nil
}

// validateUnitText is the single-line form used for Description. Spaces are
// legal inside the value, but may not lead or trail, and no other whitespace is
// accepted.
func validateUnitText(kind, v string, maxLen int) error {
	if err := validateUnitValue(kind, v, maxLen); err != nil {
		return err
	}
	if strings.ContainsAny(v, "\t\v\f\r") {
		return fmt.Errorf("%w: %s must not contain tabs", ErrUnitValueUnsafe, kind)
	}
	if strings.ContainsAny(v, " ") {
		if strings.TrimSpace(v) != v {
			return fmt.Errorf("%w: %s must not lead or trail with spaces", ErrUnitValueUnsafe, kind)
		}
		if strings.Contains(v, "  ") {
			return fmt.Errorf("%w: %s must not repeat spaces", ErrUnitValueUnsafe, kind)
		}
	}
	return nil
}

// MaxUnitStopTimeout mirrors MaxStopTimeout: a unit must not outlive the
// lifecycle bound the process enforces by more than the kill grace margin.
const MaxUnitStopTimeout = MaxStopTimeout + 30*time.Second

// UnitOptions describes one Linux/systemd unit for the Worker. Everything here
// is explicit on purpose: the renderer never guesses a user, a working
// directory, or a config path, and never runs anything.
type UnitOptions struct {
	// Name is the unit name, with or without the .service suffix.
	Name string
	// Description is the human-readable unit description.
	Description string
	// Binary is the absolute path of the worker-agent executable.
	Binary string
	// Config is the absolute --config path. systemd has no usable notion of a
	// relative config, and the CLI rejects one anyway.
	Config string
	// Root is the controlled installation root that must contain Binary and
	// Config. It is also used as WorkingDirectory.
	Root string
	// User and Group are the explicit non-root identity the unit runs as.
	User  string
	Group string
	// UID and GID, when non-nil, add the numeric identity pin systemd should
	// enforce. A supervisor-managed uid is what the platform trusts.
	UID *int
	GID *int
	// StopTimeout is the systemd timeout; the process clamps the same wait with
	// Options.StopTimeout.
	StopTimeout time.Duration
	// After lists unit dependencies. Defaults to network-online.target.
	After []string
	// Wants lists units pulled in. Defaults to network-online.target.
	Wants []string
	// ExtraSettings allows additional ExecStart args, such as --check-config.
	ExtraSettings []string
	// AllowExtras must be true for ExtraSettings to be accepted. It keeps an
	// unreviewed unit setting from sneaking into a rendered unit.
	AllowExtras bool
}

// RenderUnit produces the systemd unit text. It is pure: it does not touch the
// filesystem, systemd, or the network, so a plan can be reviewed before anyone
// installs it.
func RenderUnit(opts UnitOptions) (string, error) {
	unitName, err := normalizeUnitName(opts.Name)
	if err != nil {
		return "", err
	}
	paths, err := validateUnitPaths(opts)
	if err != nil {
		return "", err
	}
	if err := validateUnitIdentity(opts); err != nil {
		return "", err
	}
	stopTimeout, err := unitStopTimeout(opts.StopTimeout)
	if err != nil {
		return "", err
	}
	if len(opts.ExtraSettings) > 0 && !opts.AllowExtras {
		return "", ErrUnitExtraNotAllowed
	}
	for _, extra := range opts.ExtraSettings {
		if err := validateUnitExtra(extra); err != nil {
			return "", err
		}
	}

	// The description is validated as supplied: it is only ever one line and no
	// silent trimming may turn an unsafe value into an accepted one.
	desc := opts.Description
	if desc == "" {
		desc = "Crawler monitoring platform Worker agent"
	}
	if err := validateUnitText("description", desc, MaxDescriptionLength); err != nil {
		return "", err
	}
	after := opts.After
	if len(after) == 0 {
		after = []string{"network-online.target"}
	}
	wants := opts.Wants
	if len(wants) == 0 {
		wants = []string{"network-online.target"}
	}
	if err := validateUnitRefs(append(append([]string{}, after...), wants...)); err != nil {
		return "", err
	}

	args := make([]string, 0, len(opts.ExtraSettings)+2)
	// Paths were validated as whitespace-free and escape-free, so each ExecStart
	// token is unambiguous as written: systemd cannot reinterpret any part of it.
	args = append(args, paths.Binary)
	args = append(args, "--config", paths.Config)
	args = append(args, opts.ExtraSettings...)

	var b strings.Builder
	fmt.Fprintf(&b, "# Unit: %s\n", unitName)
	b.WriteString("# Rendered by crawler-platform/contracts/worker/service. Plan only.\n")
	b.WriteString("# No service is created, changed, or removed by this output.\n")
	fmt.Fprintf(&b, "[Unit]\nDescription=%s\n", desc)
	for _, a := range sortedUnique(after) {
		fmt.Fprintf(&b, "After=%s\n", a)
	}
	for _, w := range sortedUnique(wants) {
		fmt.Fprintf(&b, "Wants=%s\n", w)
	}
	b.WriteString("\n[Service]\n")
	b.WriteString("Type=simple\n")
	// WorkingDirectory and both paths are explicit absolute values: systemd must
	// never depend on the caller's environment.
	fmt.Fprintf(&b, "WorkingDirectory=%s\n", paths.Root)
	fmt.Fprintf(&b, "ExecStart=%s\n", strings.Join(args, " "))
	// Identity is explicit and non-root. When a numeric uid/gid is pinned, it is
	// the value systemd enforces and the name is only recorded as a comment, so
	// a renamed account cannot silently change who owns the process.
	if opts.UID != nil {
		fmt.Fprintf(&b, "# audited user name: %s\n", opts.User)
		fmt.Fprintf(&b, "User=%d\n", *opts.UID)
	} else {
		fmt.Fprintf(&b, "User=%s\n", opts.User)
	}
	if opts.GID != nil {
		fmt.Fprintf(&b, "# audited group name: %s\n", opts.Group)
		fmt.Fprintf(&b, "Group=%d\n", *opts.GID)
	} else {
		fmt.Fprintf(&b, "Group=%s\n", opts.Group)
	}
	// SIGTERM is translated to a lifecycle STOP by the CLI, which then waits
	// Options.StopTimeout before giving up; KillMode/TimeoutStop keep that bounded.
	b.WriteString("KillMode=mixed\n")
	b.WriteString("KillSignal=SIGTERM\n")
	fmt.Fprintf(&b, "TimeoutStartSec=%s\n", stopTimeout)
	fmt.Fprintf(&b, "TimeoutStopSec=%s\n", stopTimeout)
	b.WriteString("Restart=on-failure\n")
	b.WriteString("RestartPreventExitStatus=2\n")
	b.WriteString("SuccessExitStatus=0\n")
	b.WriteString("NoNewPrivileges=true\n")
	b.WriteString("PrivateTmp=true\n")
	b.WriteString("ProtectSystem=full\n")
	// The Worker owns its installation root (journal, spool, LocalFS actions), so
	// that one tree stays writable while the rest of the system is protected.
	fmt.Fprintf(&b, "ReadWritePaths=%s\n", paths.Root)
	b.WriteString("ProtectHome=true\n")
	b.WriteString("ProtectKernelTunables=true\n")
	b.WriteString("ProtectKernelModules=true\n")
	b.WriteString("ProtectControlGroups=true\n")
	b.WriteString("RestrictSUIDSGID=true\n")
	b.WriteString("LockPersonality=true\n")
	b.WriteString("UMask=0027\n")
	b.WriteString("\n[Install]\nWantedBy=multi-user.target\n")
	return b.String(), nil
}

// UnitPaths are the cleaned, approved paths a rendered unit may reference. The
// renderer only ever emits these values, so a unit cannot carry a trickier
// spelling of the same tree than the one that was validated.
type UnitPaths struct {
	Root   string
	Binary string
	Config string
}

// validateUnitPaths enforces the path-ownership guard: every path must be
// absolute, carry only characters systemd will not reinterpret (no control
// characters, no whitespace, no % specifier, no backslash escape), be free of
// traversal, and sit inside the installation root. Because the surviving paths
// are whitespace-free, WorkingDirectory, ReadWritePaths, and each ExecStart
// token need no quoting and cannot break out of their directive.
func validateUnitPaths(opts UnitOptions) (UnitPaths, error) {
	var paths UnitPaths
	if opts.Root == "" {
		return paths, ErrUnitRootRequired
	}
	if !path.IsAbs(opts.Root) || len(opts.Root) > MaxUnitPathLen {
		return paths, ErrUnitRootNotAbsolute
	}
	if err := validateUnitPath("root", opts.Root); err != nil {
		return paths, err
	}
	if hasDotSegment(opts.Root) {
		return paths, fmt.Errorf("%w: root escapes the owned tree", ErrUnitValueUnsafe)
	}
	root := path.Clean(opts.Root)
	for _, item := range []struct {
		kind     string
		value    string
		outside  error
		notAb    error
		required error
	}{
		{"binary", opts.Binary, ErrUnitBinaryOutsideRoot, ErrUnitBinaryNotAbsolute, ErrUnitBinaryRequired},
		{"config", opts.Config, ErrUnitConfigOutsideRoot, ErrUnitConfigNotAbsolute, ErrUnitConfigRequired},
	} {
		if item.value == "" {
			return paths, item.required
		}
		if len(item.value) > MaxUnitPathLen {
			return paths, item.notAb
		}
		if err := validateUnitPath(item.kind, item.value); err != nil {
			return paths, err
		}
		if !path.IsAbs(item.value) {
			return paths, item.notAb
		}
		// A traversal segment is an attempted escape from the owned tree, so it
		// is reported as outside the root instead of as a formatting problem.
		if hasDotSegment(item.value) {
			return paths, item.outside
		}
		cleaned := path.Clean(item.value)
		if !withinRoot(cleaned, root) {
			return paths, item.outside
		}
		if item.kind == "binary" {
			paths.Binary = cleaned
		} else {
			paths.Config = cleaned
		}
	}
	paths.Root = root
	return paths, nil
}

// hasDotSegment reports whether any path component escapes the current tree. A
// file literally named "a..b" stays legal.
func hasDotSegment(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func withinRoot(candidate, root string) bool {
	if candidate == root {
		return false
	}
	if root == "/" {
		return strings.HasPrefix(candidate, "/")
	}
	return strings.HasPrefix(candidate, root+"/")
}

func validateUnitIdentity(opts UnitOptions) error {
	if strings.TrimSpace(opts.User) == "" {
		return ErrUnitUserRequired
	}
	if strings.TrimSpace(opts.Group) == "" {
		return ErrUnitGroupRequired
	}
	if isUnsafeIdentity(opts.User) || isUnsafeIdentity(opts.Group) {
		return ErrUnitUserRequired
	}
	if opts.UID != nil && (*opts.UID < MinUID || *opts.UID > MaxUID) {
		return ErrUnitUIDOutOfRange
	}
	if opts.GID != nil && (*opts.GID < MinGID || *opts.GID > MaxGID) {
		return ErrUnitGIDOutOfRange
	}
	return nil
}

// isUnsafeIdentity rejects root and anything that could inject unit syntax.
func isUnsafeIdentity(v string) bool {
	if v == "root" || v == "0" || v == "nobody" {
		return true
	}
	for _, r := range v {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			continue
		}
		return true
	}
	return false
}

func unitStopTimeout(d time.Duration) (string, error) {
	// A negative timeout is a mistake, not a request for the default: silence
	// would let a unit outlive the process bound it is supposed to match.
	if d < 0 {
		return "", ErrUnitStopTimeoutNegative
	}
	if d == 0 {
		d = DefaultStopTimeout + 10*time.Second
	}
	if d > MaxUnitStopTimeout {
		return "", ErrUnitStopTimeoutBound
	}
	seconds := int64((d + time.Second - 1) / time.Second)
	return strconv.FormatInt(seconds, 10) + "s", nil
}

// validateUnitExtra keeps an extra ExecStart argument from becoming a unit
// directive, expanding a systemd specifier, or carrying a shell metacharacter.
func validateUnitExtra(extra string) error {
	if extra == "" || len(extra) > 256 {
		return ErrUnitExtraNotAllowed
	}
	if !strings.HasPrefix(extra, "--") {
		return ErrUnitExtraNotAllowed
	}
	// % is rejected because systemd expands specifiers inside ExecStart, so an
	// approved flag name must never smuggle one.
	if strings.ContainsAny(extra, " \t\v\f\r\n\"'`$%;|&<>\\") {
		return ErrUnitExtraNotAllowed
	}
	if strings.Contains(extra, "=") {
		return ErrUnitExtraNotAllowed
	}
	return nil
}

func validateUnitRefs(refs []string) error {
	for _, ref := range refs {
		if ref == "" || len(ref) > 255 {
			return ErrUnitNameRequired
		}
		if strings.ContainsAny(ref, " \t\v\f\r\n\"'`$%;|&<>\\") {
			return ErrUnitNameReserved
		}
		if !strings.HasSuffix(ref, ".target") && !strings.HasSuffix(ref, ".service") && !strings.HasSuffix(ref, ".socket") && !strings.HasSuffix(ref, ".timer") && !strings.HasSuffix(ref, ".path") && !strings.HasSuffix(ref, ".mount") {
			return ErrUnitNameReserved
		}
	}
	return nil
}

func normalizeUnitName(name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", ErrUnitNameRequired
	}
	if len(trimmed) > MaxNameLength+len(UnitSuffix) {
		return "", ErrNameTooLong
	}
	if err := validateName(strings.TrimSuffix(trimmed, UnitSuffix)); err != nil {
		return "", err
	}
	if !strings.HasSuffix(trimmed, UnitSuffix) {
		trimmed += UnitSuffix
	}
	if strings.EqualFold(trimmed, "system"+UnitSuffix) {
		return "", ErrUnitNameReserved
	}
	return trimmed, nil
}

// UnitFileName returns the canonical unit file name for opts.Name.
func UnitFileName(name string) (string, error) { return normalizeUnitName(name) }

func sortedUnique(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

// DefaultUnitOptions is the reviewed baseline for a Worker unit. Callers must
// still set Binary, Config, Root, User, and Group explicitly; the renderer
// rejects any of them that stay empty.
func DefaultUnitOptions(name string) UnitOptions {
	return UnitOptions{
		Name:        name,
		Description: "Crawler monitoring platform Worker agent",
	}
}
