package main

import "campuslink/internal/app"

func main() {
	if err := app.New("market-service").Run(); err != nil {
		panic(err)
	}
}
