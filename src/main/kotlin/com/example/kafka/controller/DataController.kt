package com.example.kafka.controller

import com.example.kafka.model.ConsumedRecord
import com.example.kafka.service.CsvLoaderService
import com.example.kafka.service.KafkaConsumerService
import com.example.kafka.service.KafkaProducerService
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import reactor.core.publisher.Flux

@RestController
class DataController(
    private val csvLoader: CsvLoaderService,
    private val producer: KafkaProducerService,
    private val consumer: KafkaConsumerService
) {

    @PostMapping("/load-local")
    fun loadLocal(): Map<String, Any> {
        val records = csvLoader.loadCsvAsJson()
        val count = producer.produceAll(records)
        return mapOf(
            "produced" to count,
            "topic" to producer.getTopic()
        )
    }

    @GetMapping("/next")
    fun getNext(): ResponseEntity<ConsumedRecord> {
        val record = consumer.pollNext()
        return if (record != null) {
            ResponseEntity.ok(record)
        } else {
            ResponseEntity.noContent().build()
        }
    }

    @GetMapping("/stream", produces = [MediaType.APPLICATION_NDJSON_VALUE])
    fun streamRecords(@RequestParam limit: Long?): Flux<ConsumedRecord> {
        val stream = consumer.streamRecords()
        return if (limit != null) stream.take(limit) else stream
    }

    @GetMapping("/status")
    fun status(): Map<String, Any> {
        return mapOf(
            "queueSize" to consumer.queueSize()
        )
    }
}
