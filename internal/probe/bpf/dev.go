package bpf

// The kernel's s_dev, which probe.c reads, is major<<20 | minor. stat(2)
// and the rest of the agent use glibc's encoding, which keeps the low 8
// bits of the minor at the bottom and moves the rest above the major. The
// two agree only while the minor is below 256, and anonymous devices such
// as a CephFS mount can go past that.

// userDev converts a kernel s_dev to the st_dev that stat reports.
func userDev(k uint64) uint64 {
	major := (k >> 20) & 0xfff
	minor := k & 0xfffff
	return (minor & 0xff) | (major << 8) | ((minor &^ 0xff) << 12)
}

// kernelDev converts a stat st_dev to the kernel's s_dev.
func kernelDev(u uint64) uint64 {
	major := ((u >> 8) & 0xfff) | ((u >> 32) &^ 0xfff)
	minor := (u & 0xff) | ((u >> 12) &^ 0xff)
	return (major&0xfff)<<20 | (minor & 0xfffff)
}
