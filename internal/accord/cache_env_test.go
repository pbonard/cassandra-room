package accord

import (
	"os"
	"strconv"
)

// ACCORD_TEST_CACHE_BYTES gives every node of the tests a cache budget
// (Config.CacheBytes): 1 shrinks every finished command as soon as it may be,
// so that a handler reading a heavy field without reading it back fails.
func init() {
	if v, err := strconv.ParseInt(os.Getenv("ACCORD_TEST_CACHE_BYTES"), 10, 64); err == nil {
		defaultCacheBytes = v
	}
}
