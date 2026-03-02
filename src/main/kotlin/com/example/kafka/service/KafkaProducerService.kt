package com.example.kafka.service

import org.springframework.beans.factory.annotation.Value
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import java.util.UUID

@Service
class KafkaProducerService(
    private val kafkaTemplate: KafkaTemplate<String, String>
) {
    @Value("\${app.kafka-topic}")
    private lateinit var topic: String

    fun produceAll(records: List<String>): Int {
        records.forEach { json ->
            val key = UUID.randomUUID().toString()
            kafkaTemplate.send(topic, key, json)
        }
        return records.size
    }

    fun getTopic(): String = topic
}
