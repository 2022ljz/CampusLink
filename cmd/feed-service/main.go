package main

import "campuslink/internal/app"

func main() {
	if err := app.New("feed-service").Run(); err != nil {
		panic(err)
	}
}
