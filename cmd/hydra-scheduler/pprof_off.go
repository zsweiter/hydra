//go:build !pprof

package main

import (
	"context"

	"github.com/zsweiter/hydra/pkg/logger"
)

// servePprof is left out of release builds: the profiler adds
// about 6% to the binary for something used while
// investigating. Build with the pprof tag to have it.
func servePprof(_ context.Context, addr string, log logger.Logger) {
	log.Warn("PPROF_ADDR ignored: binary built without the pprof tag (make ... EXTRA_TAGS=pprof)",
		logger.Fields{"addr": addr})
}
