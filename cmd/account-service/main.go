package main

import "campuslink/internal/app"

func main() {
	if err := app.New("account-service").Run(); err != nil {
		panic(err)
	}
}
