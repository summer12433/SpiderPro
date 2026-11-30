package project

// CheckRoot applies the same path/reparse/ownership guards to a separately
// provisioned attempt-workspace root. It creates or changes no directory/ACL.
func CheckRoot(path string) error { _, err := validateRoot("CheckRoot", path); return err }
