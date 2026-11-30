//go:build !windows && !linux

package control

import "errors"

func lockLedger(string) (func() error, error) { return nil, errors.New("unsupported platform") }
func replaceLedger(string, string) error      { return errors.New("unsupported platform") }
