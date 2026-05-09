package main

import (
	"campuslink/internal/app"
)

func main() {
	if err := app.New("gateway-service").Run(); err != nil {
		panic(err)
	}
}
