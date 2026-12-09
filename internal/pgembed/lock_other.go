//go:build !unix

package pgembed

func lockFile(string) (func(), error) { return func() {}, nil }
