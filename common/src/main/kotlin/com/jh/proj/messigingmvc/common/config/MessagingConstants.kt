package com.jh.proj.messigingmvc.common.config

object MessagingConstants {

    // Scenario 1: Raw Throughput
    const val KAFKA_THROUGHPUT_TOPIC = "benchmark.throughput"
    const val RABBIT_THROUGHPUT_EXCHANGE = "benchmark.throughput"
    const val RABBIT_THROUGHPUT_QUEUE = "benchmark.throughput.queue"
    const val RABBIT_THROUGHPUT_ROUTING_KEY = "throughput"
    const val ARTEMIS_THROUGHPUT_QUEUE = "benchmark.throughput"
    const val PULSAR_THROUGHPUT_TOPIC = "persistent://public/default/benchmark-throughput"

    // Scenario 2: Full Pipeline
    const val KAFKA_PIPELINE_TOPIC = "benchmark.pipeline"
    const val RABBIT_PIPELINE_EXCHANGE = "benchmark.pipeline"
    const val RABBIT_PIPELINE_QUEUE = "benchmark.pipeline.queue"
    const val RABBIT_PIPELINE_ROUTING_KEY = "pipeline"
    const val ARTEMIS_PIPELINE_QUEUE = "benchmark.pipeline"
    const val PULSAR_PIPELINE_TOPIC = "persistent://public/default/benchmark-pipeline"

    // Scenario 4: Ordering
    const val KAFKA_ORDERING_TOPIC = "benchmark.ordering"
    const val RABBIT_ORDERING_EXCHANGE = "benchmark.ordering"
    const val RABBIT_ORDERING_QUEUE = "benchmark.ordering.queue"
    const val RABBIT_ORDERING_ROUTING_KEY = "ordering"
    const val ARTEMIS_ORDERING_QUEUE = "benchmark.ordering"
    const val PULSAR_ORDERING_TOPIC = "persistent://public/default/benchmark-ordering"

    // Scenario 5: Kafka Streams
    const val KAFKA_STREAMS_INPUT_TOPIC = "benchmark.streams.input"
    const val KAFKA_STREAMS_OUTPUT_TOPIC = "benchmark.streams.output"
    const val KAFKA_STREAMS_STORE_NAME = "revenue-store"

    // Scenario 6: Fan-Out
    const val KAFKA_FANOUT_TOPIC = "benchmark.fanout"
    const val RABBIT_FANOUT_EXCHANGE = "benchmark.fanout"
    const val RABBIT_FANOUT_QUEUE_A = "benchmark.fanout.a"
    const val RABBIT_FANOUT_QUEUE_B = "benchmark.fanout.b"
    const val RABBIT_FANOUT_QUEUE_C = "benchmark.fanout.c"
    const val RABBIT_ROUTING_EXCHANGE = "benchmark.routing"
    const val RABBIT_ROUTING_QUEUE_PAYMENT = "benchmark.routing.payment"
    const val RABBIT_ROUTING_QUEUE_ALL = "benchmark.routing.all"
    const val RABBIT_ROUTING_QUEUE_FAILED = "benchmark.routing.failed"
    const val ARTEMIS_FANOUT_TOPIC = "benchmark.fanout.topic"
    const val PULSAR_FANOUT_TOPIC = "persistent://public/default/benchmark-fanout"
}
