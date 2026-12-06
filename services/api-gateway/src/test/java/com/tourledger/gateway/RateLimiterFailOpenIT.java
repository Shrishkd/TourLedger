package com.tourledger.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;

/**
 * Redis is unreachable: the limiter must FAIL OPEN (requests pass) and the gateway must stay ready. A rate limiter
 * protects capacity; turning a Redis outage into a full API outage would be the bigger failure.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.data.redis.host=localhost",
        "spring.data.redis.port=1",                       // nothing listens here
        "tourledger.gateway.rate-limit.writes.burst-capacity=1",
        "tourledger.gateway.rate-limit.writes.replenish-rate=1"
})
@AutoConfigureWebTestClient
class RateLimiterFailOpenIT extends GatewayTestSupport {

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        commonProperties(registry);
    }

    @Autowired
    private WebTestClient client;

    @Test
    void requestsPassAndTheGatewayStaysReadyWhileRedisIsDown() {
        backend.stubFor(any(urlPathMatching("/api/v1/.*")).willReturn(okJson("{}")));
        String jwt = token("agency-42", "customer");
        for (int i = 0; i < 5; i++) {   // burst capacity is 1: with Redis up, requests 2..5 would be rejected
            client.post().uri("/api/v1/bookings").headers(h -> h.setBearerAuth(jwt))
                    .contentType(MediaType.APPLICATION_JSON).bodyValue("{}").exchange()
                    .expectStatus().isOk();
        }
        client.get().uri("/actuator/health/readiness").exchange().expectStatus().isOk();
    }
}
