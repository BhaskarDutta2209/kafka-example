package main

import (
	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

var count int = 0

func main() {
	writer := &kafka.Writer{
		Addr:         kafka.TCP("localhost:9092"),
		Topic:        "user-notification",
		Balancer:     &kafka.LeastBytes{}, // Distributes messages based on partition size
		RequiredAcks: kafka.RequireAll,    // Wait for all replicas to acknowledge
		Async:        false,               // Synchronous writes for reliability
	}
	defer writer.Close()

	router := gin.Default()

	router.GET("/ping", func(c *gin.Context) {
		c.JSON(200, gin.H{
			"message": "pong",
		})
	})

	router.POST("/send-email", func(c *gin.Context) {
		// Enqueue send email request
		err := writer.WriteMessages(c, kafka.Message{
			Key: []byte("email"), 
			Value: []byte(`{"receiver": "bhaskardutta2209@gmail.com"}`),
		})
		if err != nil {
			c.AbortWithStatusJSON(500, gin.H{
				"error": err,
			})
		}


		// Enqueue event log request
		c.JSON(201, gin.H{
			"message": "Email request queued",
		})
	})

	router.PUT("/update", func(c *gin.Context) {
		count += 1

		// Enqueue event log request

		c.JSON(200, gin.H{
			"count": count,
		})
	})

	router.Run()
}
