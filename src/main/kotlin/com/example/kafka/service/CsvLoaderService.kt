package com.example.kafka.service

import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.io.File

@Service
class CsvLoaderService(
    private val objectMapper: ObjectMapper
) {
    @Value("\${app.csv-path}")
    private lateinit var csvPath: String

    fun loadCsvAsJson(): List<String> {
        val file = File(csvPath)
        val lines = file.readLines()
        
        if (lines.isEmpty()) return emptyList()
        
        // First line is header
        val headers = lines[0].split(",").map { it.trim() }
        
        // Rest are data rows
        return lines.drop(1).mapNotNull { line ->
            parseCsvLine(line, headers)
        }
    }

    private fun parseCsvLine(line: String, headers: List<String>): String? {
        val values = parseValues(line)
        if (values.size != headers.size) return null
        
        val map = headers.zip(values).toMap()
        return objectMapper.writeValueAsString(map)
    }

    // csv quotes
    private fun parseValues(line: String): List<String> {
        val values = mutableListOf<String>()
        var current = StringBuilder()
        var inQuotes = false
        
        for (char in line) {
            when {
                char == '"' -> inQuotes = !inQuotes
                char == ',' && !inQuotes -> {
                    values.add(current.toString().trim())
                    current = StringBuilder()
                }
                else -> current.append(char)
            }
        }
        values.add(current.toString().trim())
        return values
    }
}
