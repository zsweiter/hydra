//go:build !http

package main

import (
	"context"
	"errors"

	"github.com/zsweiter/hydra/bridge"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// gatewayBuilt: this build has no HTTP gateway (build with
// -tags http for it); loadGatewayConfig refuses GATEWAY_ADDR.
const gatewayBuilt = false

func startGateway(context.Context, config, *bridge.Bridge, storage.ScheduleStore, logger.Logger) (*gatewayServer, error) {
	return nil, errors.New("this build has no HTTP gateway")
}
