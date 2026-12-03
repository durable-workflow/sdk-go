// Package names validates names shared by the control plane and worker.
package names

import "unicode/utf8"

// Valid reports whether name fits the SDK's UTF-8 wire-name contract.
func Valid(name string) bool {
	return name != "" && len(name) <= 255 && utf8.ValidString(name)
}
