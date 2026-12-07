package bpf

import "testing"

func TestDeviceEncodingsRoundTrip(t *testing.T) {
	cases := []struct {
		major, minor uint64
		user         uint64
	}{
		{0, 42, 42},
		{8, 1, 0x801},
		{0, 300, 0x12c&0xff | (0x12c&^0xff)<<12},
	}
	for _, c := range cases {
		k := c.major<<20 | c.minor
		if got := userDev(k); got != c.user {
			t.Fatalf("userDev(%d:%d) = %#x, want %#x", c.major, c.minor, got, c.user)
		}
		if got := kernelDev(c.user); got != k {
			t.Fatalf("kernelDev(%#x) = %#x, want %#x", c.user, got, k)
		}
	}
}
