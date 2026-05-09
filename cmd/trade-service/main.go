package main

import "campuslink/internal/app"

func main() {
	if err := app.New("trade-service").Run(); err != nil {
		panic(err)
	}
}
