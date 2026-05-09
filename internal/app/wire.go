//go:build wireinject

package app

import "github.com/google/wire"

var ProviderSet = wire.NewSet(New)
