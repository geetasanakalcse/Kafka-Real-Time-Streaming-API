package com.example.kafka.model

import com.fasterxml.jackson.annotation.JsonRawValue

data class ConsumedRecord(
    val key: String,
    @JsonRawValue
    val value: String,
    val topic: String,
    val partition: Int,
    val offset: Long
)
