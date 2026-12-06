package com.tourledger.notification;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;

import static org.assertj.core.api.Assertions.assertThat;

/** Smoke test: the context starts and the Kubernetes probes report UP. Replaced by Testcontainers ITs in later phases. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class NotificationServiceApplicationTests {

    @Autowired
    private TestRestTemplate rest;

    @Test
    void livenessAndReadinessProbesAreUp() {
        assertThat(rest.getForObject("/actuator/health/liveness", String.class)).contains("\"UP\"");
        assertThat(rest.getForObject("/actuator/health/readiness", String.class)).contains("\"UP\"");
    }
}
