plugins {
    kotlin("plugin.spring")
    id("org.springframework.boot")
    id("io.spring.dependency-management")
}

dependencies {
    implementation(project(":common"))

    // Web (blocking MVC)
    implementation("org.springframework.boot:spring-boot-starter-webmvc")

    // Kafka
    implementation("org.springframework.boot:spring-boot-starter-kafka")

    // RabbitMQ
    implementation("org.springframework.boot:spring-boot-starter-amqp")
    implementation("org.springframework.amqp:spring-rabbit-stream")

    // ActiveMQ Artemis
    implementation("org.springframework.boot:spring-boot-starter-artemis")

    // Apache Pulsar
    implementation("org.springframework.boot:spring-boot-starter-pulsar")

    // Monitoring
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")

    // Test
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.bootBuildImage {
    runImage = "paketobuildpacks/ubuntu-noble-run:latest"
}
