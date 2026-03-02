package com.example.kafka.service

import com.example.kafka.model.ConsumedRecord
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Service
import reactor.core.publisher.Flux
import reactor.core.publisher.Sinks
import java.util.concurrent.LinkedBlockingQueue

@Service
class KafkaConsumerService {

    private val queue = LinkedBlockingQueue<ConsumedRecord>()
    private val sink = Sinks.many().replay().all<ConsumedRecord>()

    @KafkaListener(topics = ["\${app.kafka-topic}"])
    fun consume(record: ConsumerRecord<String, String>) {
        val consumed = ConsumedRecord(
            key = record.key() ?: "",
            value = record.value(),
            topic = record.topic(),
            partition = record.partition(),
            offset = record.offset()
        )
        
        queue.offer(consumed)
        sink.tryEmitNext(consumed)
    }

    fun pollNext(): ConsumedRecord? = queue.poll()

    fun streamRecords(): Flux<ConsumedRecord> = sink.asFlux()

    fun queueSize(): Int = queue.size
}
