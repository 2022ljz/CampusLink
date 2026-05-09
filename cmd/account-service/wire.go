//go:build wireinject

package main

import (
	"campuslink/internal/app"

	"github.com/go-kratos/kratos/v2"
	"github.com/google/wire"
)

func provideServiceName() string {
	return "account-service"
}

func initializeApp() *kratos.App {
	wire.Build(provideServiceName, app.ProviderSet)
	return nil
}
