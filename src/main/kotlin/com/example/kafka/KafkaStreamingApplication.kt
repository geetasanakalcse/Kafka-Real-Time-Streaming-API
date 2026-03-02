package com.example.kafka

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class KafkaStreamingApplication

fun main(args: Array<String>) {      //entry point of program
    runApplication<KafkaStreamingApplication>(*args)
}
