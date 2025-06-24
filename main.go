package main

import (
	"server/internal/server"

	"github.com/sirupsen/logrus"
)

func main() {
	log := logrus.New()
	log.Formatter = &logrus.TextFormatter{
		TimestampFormat: "2006-01-02 15:04:05.000000",
		FullTimestamp:   true,
	}
	log.SetLevel(logrus.DebugLevel)

	err := server.RunServerApp(log)
	if err != nil {
		log.Fatalf("error: %v\n", err.Error())
	}
}
