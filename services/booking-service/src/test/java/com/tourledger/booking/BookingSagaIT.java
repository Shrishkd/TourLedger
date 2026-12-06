package com.tourledger.booking;

import com.fasterxml.jackson.databind.JsonNode;
import com.tourledger.events.booking.BookingConfirmed;
import com.tourledger.events.booking.BookingFailed;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.MappingBuilder;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.StreamSupport;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.putRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The booking saga end to end: real Postgres (Testcontainers), suppliers faked with WireMock so every failure mode
 * (5xx, timeouts, rejections, refused confirms) can be produced on demand.
 *
 * <p>Every test waits until its saga reaches a terminal or parked state, so no saga of one test is still talking to
 * WireMock when the next test resets it. Request counts are filtered by the test's own saga id.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "tourledger.saga.poll-interval=200ms",
        "tourledger.saga.retry-base=100ms",
        "tourledger.saga.retry-max=500ms",
        "tourledger.supplier-client.read-timeout=500ms",
        "resilience4j.retry.configs.default.wait-duration=50ms",
        "tourledger.saga.compensation-max-attempts=3",
        "tourledger.outbox.schema-registry-url=mock://booking-it"
})
@Import(TestcontainersConfiguration.class)
class BookingSagaIT {

    private static final String TOUR = "7f3c0000-0000-4000-8000-000000000001";   // demo seed
    private static final String PARIS = "7f3c0000-0000-4000-8000-0000000000a1";
    private static final String BRUSSELS = "7f3c0000-0000-4000-8000-0000000000b1";
    private static final String HOLDS = "/api/v1/holds/.*";

    static final WireMockServer supplier = new WireMockServer(options().dynamicPort());

    static {
        supplier.start();
    }

    @DynamicPropertySource
    static void supplierUrl(DynamicPropertyRegistry registry) {
        registry.add("tourledger.supplier-client.base-url", supplier::baseUrl);
    }

    @AfterAll
    static void stopSupplier() {
        supplier.stop();
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private CircuitBreakerRegistry breakers;

    @Autowired
    private JdbcClient jdbc;

    private final KafkaAvroDeserializer avro = new KafkaAvroDeserializer();

    {
        avro.configure(Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://booking-it",
                KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true), false);
    }

    @BeforeEach
    void healthySupplier() {
        supplier.resetAll();
        breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset); // a test's 503 storm must not leak
        supplier.stubFor(put(urlPathMatching(HOLDS)).atPriority(10)
                .willReturn(okJson(holdBody("HELD", null)).withStatus(201)));
        supplier.stubFor(post(urlPathMatching(HOLDS + "/confirm")).atPriority(10)
                .willReturn(okJson("{\"status\":\"CONFIRMED\",\"confirmationRef\":\"CNF-" + UUID.randomUUID() + "\"}")));
        supplier.stubFor(post(urlPathMatching(HOLDS + "/release")).atPriority(10)
                .willReturn(okJson("{\"status\":\"RELEASED\"}")));
    }

    @Test
    void probesAndOpenApiAreUp() {
        assertThat(rest.getForObject("/actuator/health/readiness", String.class)).contains("\"UP\"");
        assertThat(rest.getForObject("/v3/api-docs", String.class)).contains("/api/v1/bookings");
    }

    @Test
    void createsAndReadsTours() {
        String code = "T-" + UUID.randomUUID().toString().substring(0, 8);
        ResponseEntity<JsonNode> created = rest.postForEntity("/api/v1/tours", Map.of(
                "code", code, "name", "Rome weekend", "startDate", "2027-06-04", "endDate", "2027-06-06",
                "segments", List.of(Map.of("city", "Rome", "countryCode", "IT",
                        "startDate", "2027-06-04", "endDate", "2027-06-06"))), JsonNode.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getLocation()).isNotNull();
        JsonNode fetched = rest.getForObject(created.getHeaders().getLocation(), JsonNode.class);
        assertThat(fetched.get("code").asText()).isEqualTo(code);
        assertThat(fetched.get("segments")).hasSize(1);

        ResponseEntity<JsonNode> invalid = rest.postForEntity("/api/v1/tours", Map.of(
                "code", code + "-X", "name", "Broken", "startDate", "2027-06-04", "endDate", "2027-06-05",
                "segments", List.of(Map.of("city", "Rome", "countryCode", "IT",
                        "startDate", "2027-06-04", "endDate", "2027-06-09"))), JsonNode.class);
        assertThat(invalid.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
    }

    @Test
    void happyPathHoldsAndConfirmsEveryLineExactlyOnce() {
        String bookingId = requestBooking(null, "HTL-" + UUID.randomUUID()).getBody().get("bookingId").asText();

        JsonNode booking = awaitStatus(bookingId, "CONFIRMED");

        assertThat(booking.at("/saga/status").asText()).isEqualTo("COMPLETED");
        assertThat(booking.get("lines")).allSatisfy(line -> {
            assertThat(line.get("status").asText()).isEqualTo("CONFIRMED");
            assertThat(line.get("supplierReference").asText()).startsWith("CNF-");
        });
        String sagaId = booking.at("/saga/sagaId").asText();
        assertThat(holdRequests(sagaId)).hasSize(3);
        supplier.verify(3, postRequestedFor(urlPathMatching(keyPrefix(sagaId) + ".*/confirm")));
        // the idempotency key sent to the supplier is <sagaId>:<lineId> (the ':' travels URL-encoded as %3A)
        assertThat(holdRequests(sagaId)).extracting(BookingSagaIT::decodedUrl)
                .containsExactlyInAnyOrderElementsOf(StreamSupport.stream(booking.get("lines").spliterator(), false)
                        .map(line -> "/api/v1/holds/" + sagaId + ":" + line.get("id").asText()).toList());

        List<SpecificRecord> events = outboxEvents(bookingId);
        assertThat(events).extracting(e -> e.getSchema().getName())
                .containsExactly("BookingRequested", "BookingConfirmed");
        BookingConfirmed confirmed = (BookingConfirmed) events.get(1);
        assertThat(confirmed.getMetadata().getCorrelationId()).isEqualTo(sagaId);
        assertThat(confirmed.getTotalSellPrice().getAmountMinor()).isEqualTo(390_000L);
        assertThat(confirmed.getLines()).allSatisfy(l -> assertThat(l.getSupplierReference()).startsWith("CNF-"));
    }

    @Test
    void clientRetriesWithSameIdempotencyKeyGetTheSameBooking() {
        String key = "order-" + UUID.randomUUID();
        String product = "HTL-" + UUID.randomUUID();

        ResponseEntity<JsonNode> first = requestBooking(key, product);
        ResponseEntity<JsonNode> retry = requestBooking(key, product);
        ResponseEntity<JsonNode> reuse = requestBooking(key, "HTL-OTHER");

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(first.getHeaders().getLocation()).isNotNull();
        assertThat(retry.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(retry.getHeaders().getFirst("Idempotent-Replayed")).isEqualTo("true");
        assertThat(retry.getBody().get("bookingId")).isEqualTo(first.getBody().get("bookingId"));
        assertThat(reuse.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);

        awaitStatus(first.getBody().get("bookingId").asText(), "CONFIRMED");
    }

    @Test
    void unknownHoldOutcomeIsRetriedWithTheSameKeyUntilTheSupplierAnswers() {
        String product = "HTL-" + UUID.randomUUID();
        // 4 x 503, then HELD: the first saga run exhausts its in-call retries (3) and parks the saga as UNKNOWN,
        // the recovery poller resumes it and the same key finally succeeds.
        String state = Scenario.STARTED;
        for (int i = 1; i <= 4; i++) {
            supplier.stubFor(holdOf(product).inScenario("flaky").whenScenarioStateIs(state)
                    .willReturn(aResponse().withStatus(503)).willSetStateTo("failed-" + i));
            state = "failed-" + i;
        }
        supplier.stubFor(holdOf(product).inScenario("flaky").whenScenarioStateIs(state)
                .willReturn(okJson(holdBody("HELD", null)).withStatus(201)));

        String bookingId = requestBooking(null, product).getBody().get("bookingId").asText();
        JsonNode booking = awaitStatus(bookingId, "CONFIRMED");

        String sagaId = booking.at("/saga/sagaId").asText();
        List<LoggedRequest> flaky = holdRequests(sagaId).stream()
                .filter(r -> r.getBodyAsString().contains(product)).toList();
        assertThat(flaky).hasSizeGreaterThanOrEqualTo(5);
        assertThat(flaky).extracting(LoggedRequest::getUrl).containsOnly(flaky.getFirst().getUrl());
        // > 3 calls = more than one saga run (in-call retries stop at 3): the poller resumed the parked saga
    }

    @Test
    void timeoutIsAnUnknownOutcomeNotARejection() {
        String product = "HTL-" + UUID.randomUUID();
        // First answer arrives after the 500ms read timeout (the "lost response" case): the hold may exist at the
        // supplier, so the client must retry with the same key, never treat it as a "no".
        supplier.stubFor(holdOf(product).inScenario("slow").whenScenarioStateIs(Scenario.STARTED)
                .willReturn(okJson(holdBody("HELD", null)).withStatus(201).withFixedDelay(1500))
                .willSetStateTo("fast"));
        supplier.stubFor(holdOf(product).inScenario("slow").whenScenarioStateIs("fast")
                .willReturn(okJson(holdBody("HELD", null))));

        String bookingId = requestBooking(null, product).getBody().get("bookingId").asText();
        JsonNode booking = awaitStatus(bookingId, "CONFIRMED");

        List<LoggedRequest> calls = holdRequests(booking.at("/saga/sagaId").asText()).stream()
                .filter(r -> r.getBodyAsString().contains(product)).toList();
        assertThat(calls).hasSizeGreaterThanOrEqualTo(2);
        assertThat(calls).extracting(LoggedRequest::getUrl).containsOnly(calls.getFirst().getUrl());
    }

    @Test
    void definitiveRejectionReleasesEveryOtherLineThenFailsTheBooking() {
        String product = "HTL-" + UUID.randomUUID();
        supplier.stubFor(holdOf(product).willReturn(okJson(holdBody("REJECTED", "SOLD_OUT")).withStatus(201)));

        String bookingId = requestBooking(null, product).getBody().get("bookingId").asText();
        JsonNode booking = awaitStatus(bookingId, "FAILED");

        assertThat(booking.at("/saga/status").asText()).isEqualTo("COMPENSATED");
        assertThat(booking.get("failureReason").asText()).startsWith("SUPPLIER_REJECTED").contains("SOLD_OUT");
        assertThat(booking.get("lines")).extracting(l -> l.get("status").asText())
                .containsExactlyInAnyOrder("REJECTED", "RELEASED", "RELEASED");
        String sagaId = booking.at("/saga/sagaId").asText();
        // the two HELD lines are released (with their own hold keys); the rejected one holds nothing
        assertThat(releaseRequests(sagaId)).hasSize(2);
        supplier.verify(0, postRequestedFor(urlPathMatching(keyPrefix(sagaId) + ".*/confirm")));

        // outbox: BookingRequested, then BookingFailed, nothing in between
        List<SpecificRecord> events = outboxEvents(bookingId);
        assertThat(events).extracting(e -> e.getSchema().getName()).containsExactly("BookingRequested", "BookingFailed");
        BookingFailed failed = (BookingFailed) events.get(1);
        assertThat(failed.getReasonCode()).isEqualTo("SUPPLIER_REJECTED");
        assertThat(failed.getMetadata().getCorrelationId()).isEqualTo(sagaId);
    }

    @Test
    void refusedConfirmationReleasesEveryLine() {
        supplier.stubFor(post(urlPathMatching(HOLDS + "/confirm")).atPriority(1).willReturn(aResponse()
                .withStatus(409).withHeader("Content-Type", "application/problem+json")
                .withBody("{\"status\":409,\"holdStatus\":\"EXPIRED\"}")));

        String bookingId = requestBooking(null, "HTL-" + UUID.randomUUID()).getBody().get("bookingId").asText();
        JsonNode booking = awaitStatus(bookingId, "FAILED");

        assertThat(booking.get("failureReason").asText()).startsWith("SUPPLIER_CONFIRM_REFUSED").contains("HOLD_EXPIRED");
        assertThat(booking.get("lines")).allSatisfy(l -> assertThat(l.get("status").asText()).isEqualTo("RELEASED"));
        assertThat(releaseRequests(booking.at("/saga/sagaId").asText())).hasSize(3);
    }

    @Test
    void releaseWithUnknownOutcomeIsRetriedUntilTheSupplierAnswers() {
        String product = "HTL-" + UUID.randomUUID();
        supplier.stubFor(holdOf(product).willReturn(okJson(holdBody("REJECTED", "SOLD_OUT")).withStatus(201)));
        // 7 x 503: more than one saga run can absorb (2 lines x 3 in-call attempts), so the saga must park the
        // compensation with UNKNOWN outcomes and resume it later, with the same keys.
        String state = Scenario.STARTED;
        for (int i = 1; i <= 7; i++) {
            supplier.stubFor(anyRelease().inScenario("flaky-release").whenScenarioStateIs(state)
                    .willReturn(aResponse().withStatus(503)).willSetStateTo("failed-" + i));
            state = "failed-" + i;
        }
        supplier.stubFor(anyRelease().inScenario("flaky-release").whenScenarioStateIs(state)
                .willReturn(okJson("{\"status\":\"RELEASED\"}")));

        String bookingId = requestBooking(null, product).getBody().get("bookingId").asText();
        JsonNode booking = awaitStatus(bookingId, "FAILED");

        assertThat(booking.at("/saga/status").asText()).isEqualTo("COMPENSATED");
        assertThat(releaseRequests(booking.at("/saga/sagaId").asText())).hasSizeGreaterThanOrEqualTo(9);
    }

    @Test
    void compensationThatKeepsFailingNeedsAttentionAndCanBeRetriedByAnOperator() {
        String product = "HTL-" + UUID.randomUUID();
        supplier.stubFor(holdOf(product).willReturn(okJson(holdBody("REJECTED", "SOLD_OUT")).withStatus(201)));
        supplier.stubFor(post(urlPathMatching(HOLDS + "/release")).atPriority(1).willReturn(aResponse().withStatus(503)));

        String bookingId = requestBooking(null, product).getBody().get("bookingId").asText();
        JsonNode parked = awaitSaga(bookingId, "NEEDS_ATTENTION");
        String sagaId = parked.at("/saga/sagaId").asText();

        assertThat(parked.get("status").asText()).isEqualTo("PENDING");   // never FAILED while lines may be held
        assertThat(rest.getForObject("/api/v1/admin/sagas/needs-attention", JsonNode.class).findValuesAsText("sagaId"))
                .contains(sagaId);

        // the supplier recovers, the operator retries
        supplier.resetAll();
        healthySupplier();
        ResponseEntity<JsonNode> retry = rest.postForEntity("/api/v1/admin/sagas/{id}/retry-compensation", null,
                JsonNode.class, sagaId);
        assertThat(retry.getStatusCode()).isEqualTo(HttpStatus.OK);

        assertThat(awaitStatus(bookingId, "FAILED").at("/saga/status").asText()).isEqualTo("COMPENSATED");
        assertThat(rest.postForEntity("/api/v1/admin/sagas/{id}/retry-compensation", null, String.class, sagaId)
                .getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    void cancellationQuoteUsesEachSuppliersWorkingCalendar() {
        String bookingId = requestBooking(null, "HTL-" + UUID.randomUUID()).getBody().get("bookingId").asText();
        awaitStatus(bookingId, "CONFIRMED");

        JsonNode quote = rest.getForObject("/api/v1/bookings/{id}/cancellation-quote?date=2027-04-30",
                JsonNode.class, bookingId);

        // hotel (FR, 3 working days before Mon 3 May): deadline Wed 28 Apr -> 50% of 2000.00
        // coach (FR, 1 working day before Tue 4 May): deadline Mon 3 May -> free
        // guide (BE, 2 working days before Fri 7 May; Thu 6 May is Ascension): deadline Tue 4 May -> free
        assertThat(quote.findValues("freeCancellationDeadline")).extracting(JsonNode::asText)
                .containsExactly("2027-04-28", "2027-05-03", "2027-05-04");
        assertThat(quote.at("/supplierPenalty/amount").asText()).isEqualTo("1000.00");
        assertThat(quote.at("/customerRefund/amount").asText()).isEqualTo("2900.00");
    }

    @Test
    void unknownBookingIs404AndInvalidRequestIs400() {
        assertThat(rest.getForEntity("/api/v1/bookings/{id}", String.class, UUID.randomUUID()).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(rest.postForEntity("/api/v1/bookings", Map.of("tourId", TOUR), String.class).getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
    }

    // ------------------------------------------------------------------ helpers

    private ResponseEntity<JsonNode> requestBooking(String idempotencyKey, String hotelProduct) {
        Map<String, Object> body = Map.of(
                "tourId", TOUR,
                "customerId", "agency-42",
                "lines", List.of(
                        line(PARIS, "HOTEL", "HTL-PAR-001", hotelProduct, "2027-05-03", 20, "100.00", "130.00", 3, 50),
                        line(PARIS, "COACH", "BUS-FR-42", "COACH-49", "2027-05-04", 1, "800.00", "1000.00", 1, 100),
                        line(BRUSSELS, "GUIDE", "GDE-BRU-7", "FULL-DAY-EN", "2027-05-07", 1, "250.00", "300.00", 2, 100)));
        HttpHeaders headers = new HttpHeaders();
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return rest.postForEntity("/api/v1/bookings", new HttpEntity<>(body, headers), JsonNode.class);
    }

    private static Map<String, Object> line(String segment, String type, String supplierId, String product,
                                            String date, int qty, String cost, String sell, int freeDays, int pct) {
        return Map.of("segmentId", segment, "supplierType", type, "supplierId", supplierId, "productCode", product,
                "serviceDate", date, "quantity", qty,
                "unitCost", Map.of("amount", cost, "currency", "EUR"),
                "unitSellPrice", Map.of("amount", sell, "currency", "EUR"),
                "cancellationPolicy", Map.of("freeCancellationWorkingDays", freeDays, "penaltyPercentAfterDeadline", pct));
    }

    private static MappingBuilder holdOf(String product) {
        return put(urlPathMatching(HOLDS)).atPriority(1)
                .withRequestBody(matchingJsonPath("$.productCode", equalTo(product)));
    }

    private static MappingBuilder anyRelease() {
        return post(urlPathMatching(HOLDS + "/release")).atPriority(1);
    }

    /** Outbox rows of one booking in commit order, decoded with the same (mock) Schema Registry the service used. */
    private List<SpecificRecord> outboxEvents(String bookingId) {
        return jdbc.sql("SELECT payload FROM outbox WHERE aggregate_id = :id ORDER BY created_at, event_type DESC")
                .param("id", bookingId)
                .query((rs, i) -> (SpecificRecord) avro.deserialize("tourledger.booking.events", rs.getBytes(1)))
                .list();
    }

    private static List<LoggedRequest> releaseRequests(String sagaId) {
        return supplier.findAll(postRequestedFor(urlPathMatching(keyPrefix(sagaId) + "[^/]+/release")));
    }

    private static String holdBody(String status, String reason) {
        return "{\"holdId\":\"" + UUID.randomUUID() + "\",\"status\":\"" + status + "\""
                + (reason == null ? "" : ",\"rejectionReason\":\"" + reason + "\"") + "}";
    }

    private static List<LoggedRequest> holdRequests(String sagaId) {
        return supplier.findAll(putRequestedFor(urlPathMatching(keyPrefix(sagaId) + "[^/]+")));
    }

    /** Path prefix of every hold key of one saga; matches ':' raw or URL-encoded. */
    private static String keyPrefix(String sagaId) {
        return "/api/v1/holds/" + sagaId + "(:|%3A)";
    }

    private static String decodedUrl(LoggedRequest request) {
        return URLDecoder.decode(request.getUrl(), StandardCharsets.UTF_8);
    }

    private JsonNode awaitStatus(String bookingId, String status) {
        return await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100))
                .until(() -> rest.getForObject("/api/v1/bookings/{id}", JsonNode.class, bookingId),
                        b -> status.equals(b.get("status").asText()));
    }

    private JsonNode awaitSaga(String bookingId, String sagaStatus) {
        return await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(100))
                .until(() -> rest.getForObject("/api/v1/bookings/{id}", JsonNode.class, bookingId),
                        b -> sagaStatus.equals(b.at("/saga/status").asText()));
    }
}
