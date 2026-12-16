package integration

import (
	"os"
	"strconv"
	"testing"
	"time"
)

// Dimension E: TTL / expiry semantics. Covers the TTL/PTTL/PERSIST reply sentinels, the
// value reported right after EXPIRE (within a 1s tolerance since it counts down), and that
// a key actually disappears once its TTL elapses. The exact inclusive-vs-exclusive expiry
// boundary (redimos IsExpired uses exp<=now, a deliberate Pika-3.2 alignment) is documented
// separately and not asserted here because it is a sub-second edge that cannot be pinned
// deterministically.

func TestDiffTTLSemantics(t *testing.T) {
	d := newDiffer(t)

	sk := d.k("s")
	d.eq("SET", bs("SET"), sk, bs("v"))
	d.eq("TTL no-expire -> -1", bs("TTL"), sk)
	d.eq("PTTL no-expire -> -1", bs("PTTL"), sk)

	d.eq("EXPIRE 1000 -> 1", bs("EXPIRE"), sk, bs("1000"))
	d.eqIntClose("TTL after EXPIRE ~1000", 1, bs("TTL"), sk)
	d.eqIntClose("PTTL after EXPIRE ~1000000ms", 1500, bs("PTTL"), sk)

	d.eq("PERSIST -> 1", bs("PERSIST"), sk)
	d.eq("TTL after PERSIST -> -1", bs("TTL"), sk)
	d.eq("PERSIST again -> 0", bs("PERSIST"), sk)

	// EXPIRE / PEXPIRE / TTL sentinels on an absent key.
	miss := d.k("missing")
	d.eq("EXPIRE absent -> 0", bs("EXPIRE"), miss, bs("100"))
	d.eq("PEXPIRE absent -> 0", bs("PEXPIRE"), miss, bs("100"))
	d.eq("PERSIST absent -> 0", bs("PERSIST"), miss)
	d.eq("TTL absent -> -2", bs("TTL"), miss)
	d.eq("PTTL absent -> -2", bs("PTTL"), miss)

	// SET clears a prior TTL (Redis semantics).
	tk := d.k("reset")
	d.eq("SET with future expire", bs("SET"), tk, bs("v"))
	d.eq("EXPIRE 1000", bs("EXPIRE"), tk, bs("1000"))
	d.eq("SET overwrites and clears TTL", bs("SET"), tk, bs("v2"))
	d.eq("TTL after overwrite -> -1", bs("TTL"), tk)
}

// TestDiffExpiryActuallyExpires verifies passive/lazy expiry parity using second
// granularity. REDIMOS_INTEGRATION_TTL_TOLERANCE extends both the TTL and sleep so
// sequential cloud requests cannot consume the default one-second pre-expiry window.
func TestDiffExpiryActuallyExpires(t *testing.T) {
	d := newDiffer(t)

	k := d.k("short")
	ttlSeconds := int64(1)
	delay := 1500 * time.Millisecond
	if value := os.Getenv("REDIMOS_INTEGRATION_TTL_TOLERANCE"); value != "" {
		extra, err := time.ParseDuration(value)
		if err != nil || extra < 0 {
			t.Fatalf("invalid REDIMOS_INTEGRATION_TTL_TOLERANCE %q", value)
		}
		ttlSeconds += int64((extra + time.Second - 1) / time.Second)
		delay += extra
	}
	d.eq("SET", bs("SET"), k, bs("v"))
	d.eq("EXPIRE -> 1", bs("EXPIRE"), k, bs(strconv.FormatInt(ttlSeconds, 10)))
	d.eq("EXISTS before expiry -> 1", bs("EXISTS"), k)

	time.Sleep(delay)

	// Gone from both after the TTL elapses.
	d.eq("GET after expiry -> nil", bs("GET"), k)
	d.eq("EXISTS after expiry -> 0", bs("EXISTS"), k)
	d.eq("TTL after expiry -> -2", bs("TTL"), k)
	d.eq("TYPE after expiry -> none", bs("TYPE"), k)
}
