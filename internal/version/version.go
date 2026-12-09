// Package version is the release of the binary that is running.
package version

import "strings"

// Version is set with -X at link time. The RPM build passes the package
// version and release. An unstamped build reports "dev".
var Version string

// String is the version to show. A stamped build returns that stamp.
// Anything else returns "dev".
func String() string {
	if v := strings.TrimSpace(Version); v != "" {
		return v
	}
	return "dev"
}
