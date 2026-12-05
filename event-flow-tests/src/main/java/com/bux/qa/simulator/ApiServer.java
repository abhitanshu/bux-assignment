package com.bux.qa.simulator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Simulated REST side of the Cash &amp; Transfer service (/api/v1) on the JDK HTTP server.
 * POST /transfers validates, records the transfer as PENDING and publishes TransferInitiated.
 * GET endpoints read the query-side views kept up to date by the Read Model Updater.
 * /__sim/* are test-only control routes.
 */
final class ApiServer implements AutoCloseable {
    private static final ObjectMapper JSON = ConsumerService.JSON;
    private static final String TOKEN = "Bearer test-token-qa-001";
    private static final Pattern AMOUNT = Pattern.compile("^[0-9]+(\\.[0-9]{1,2})?$");
    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");

    private final SimStore store;
    private final KafkaProducer<String, String> producer;
    private final HttpServer server;

    ApiServer(SimStore store, KafkaProducer<String, String> producer, int port) throws IOException {
        this.store = store;
        this.producer = producer;
        this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", this::route);
        server.start();
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1";
    }

    private record Reply(int status, Object body) {}

    private void route(HttpExchange ex) throws IOException {
        Reply reply;
        try {
            reply = dispatch(ex.getRequestMethod(), ex.getRequestURI().getPath(), query(ex), ex);
        } catch (Exception e) {
            reply = new Reply(500, error("INTERNAL", e.getMessage()));
        }
        byte[] bytes = JSON.writeValueAsBytes(reply.body());
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(reply.status(), bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    private Reply dispatch(String method, String path, Map<String, String> q, HttpExchange ex) throws Exception {
        // ---- test-only control routes ----
        if (method.equals("POST") && path.equals("/__sim/accounts")) {
            JsonNode b = body(ex);
            SimStore.Account a = new SimStore.Account();
            a.accountId = b.get("accountId").asText();
            a.ownerId = b.get("ownerId").asText();
            a.currency = b.get("currency").asText();
            a.status = b.get("status").asText();
            a.balance = new BigDecimal(b.get("balance").asText());
            a.createdAt = Instant.now().toString();
            store.accounts.put(a.accountId, a);
            return new Reply(201, Map.of("ok", true));
        }
        if (method.equals("POST") && path.equals("/__sim/faults")) {
            JsonNode b = body(ex);
            store.faults.put(b.get("sourceAccountId").asText(), b.get("failureReason").asText());
            return new Reply(201, Map.of("ok", true));
        }
        if (method.equals("POST") && path.equals("/__sim/holds")) {
            store.holds.add(body(ex).get("sourceAccountId").asText());
            return new Reply(201, Map.of("ok", true));
        }

        // ---- /api/v1 ----
        if (!path.startsWith("/api/v1/")) return new Reply(404, error("NOT_FOUND", path));
        if (!TOKEN.equals(ex.getRequestHeaders().getFirst("Authorization"))) return new Reply(401, error("UNAUTHORIZED", null));
        String p = path.substring("/api/v1".length());
        Matcher m;

        if (method.equals("GET") && (m = match("/accounts/([^/]+)", p)) != null) {
            SimStore.Account a = store.accounts.get(m.group(1));
            if (a == null) return new Reply(404, error("ACCOUNT_NOT_FOUND", null));
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("accountId", a.accountId); out.put("ownerId", a.ownerId); out.put("currency", a.currency);
            out.put("balance", a.balance.setScale(2).toPlainString()); out.put("status", a.status); out.put("createdAt", a.createdAt);
            return new Reply(200, out);
        }
        if (method.equals("POST") && p.equals("/transfers")) return createTransfer(ex);
        if (method.equals("GET") && (m = match("/transfers/([^/]+)", p)) != null) {
            SimStore.Transfer t = store.transferView.get(m.group(1));
            return t == null ? new Reply(404, error("TRANSFER_NOT_FOUND", null)) : new Reply(200, transferJson(t));
        }
        if (method.equals("POST") && (m = match("/transfers/([^/]+)/cancel", p)) != null) {
            SimStore.Transfer t = store.transferView.get(m.group(1));
            if (t == null) return new Reply(404, error("TRANSFER_NOT_FOUND", null));
            if (!t.status.equals("PENDING")) return new Reply(409, error("TRANSFER_NOT_PENDING", null));
            Map<String, Object> ev = new LinkedHashMap<>();
            ev.put("eventId", UUID.randomUUID().toString()); ev.put("eventType", "TransferCancelled");
            ev.put("occurredAt", Instant.now().toString()); ev.put("transferId", t.transferId);
            send("bux.transfers.events", t.transferId, ev);
            return new Reply(200, Map.of("transferId", t.transferId, "status", "CANCELLED"));
        }
        if (method.equals("GET") && p.equals("/transfers")) {
            List<Object> rows = store.transferView.values().stream()
                    .filter(t -> q.get("accountId") == null || q.get("accountId").equals(t.sourceAccountId) || q.get("accountId").equals(t.destinationAccountId))
                    .filter(t -> q.get("status") == null || q.get("status").equals(t.status))
                    .filter(t -> inRange(t.createdAt, q))
                    .sorted(Comparator.comparing(t -> t.createdAt))
                    .map(t -> (Object) transferJson(t)).toList();
            return page(rows, q);
        }
        if (method.equals("GET") && (m = match("/settlements/([^/]+)", p)) != null) {
            SimStore.Settlement s = store.settlementView.get(m.group(1));
            return s == null ? new Reply(404, error("SETTLEMENT_NOT_FOUND", null)) : new Reply(200, s);
        }
        if (method.equals("GET") && p.equals("/settlements")) {
            List<Object> rows = store.settlementView.values().stream().filter(s -> inRange(s.settledAt(), q))
                    .sorted(Comparator.comparing(SimStore.Settlement::settledAt)).map(s -> (Object) s).toList();
            return page(rows, q);
        }
        return new Reply(404, error("NOT_FOUND", path));
    }

    private Reply createTransfer(HttpExchange ex) throws Exception {
        String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        String key = ex.getRequestHeaders().getFirst("Idempotency-Key");
        String fingerprint = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.UTF_8)));
        if (key != null && store.idempotencyKeys.containsKey(key)) {
            SimStore.IdempotentResponse seen = store.idempotencyKeys.get(key);
            return seen.fingerprint().equals(fingerprint) ? new Reply(seen.status(), seen.body()) : new Reply(409, error("IDEMPOTENCY_KEY_REUSED", null));
        }
        JsonNode b;
        try {
            b = JSON.readTree(raw);
        } catch (Exception e) {
            return new Reply(400, error("INVALID_REQUEST", "body is not JSON"));
        }
        String invalid = validate(b);
        if (invalid != null) return new Reply(400, error("INVALID_REQUEST", invalid));

        SimStore.Account from = store.accounts.get(b.get("sourceAccountId").asText());
        SimStore.Account to = store.accounts.get(b.get("destinationAccountId").asText());
        if (from == null || to == null) return new Reply(404, error("ACCOUNT_NOT_FOUND", null));
        if (!from.status.equals("ACTIVE") || !to.status.equals("ACTIVE")) return new Reply(422, error("ACCOUNT_NOT_ACTIVE", null));
        if (from.balance.compareTo(new BigDecimal(b.get("amount").asText())) < 0) return new Reply(402, error("INSUFFICIENT_FUNDS", null));

        SimStore.Transfer t = new SimStore.Transfer();
        t.transferId = "trf-" + UUID.randomUUID();
        t.status = "PENDING";
        t.sourceAccountId = from.accountId;
        t.destinationAccountId = to.accountId;
        t.amount = b.get("amount").asText();
        t.currency = b.get("currency").asText();
        t.reference = b.hasNonNull("reference") ? b.get("reference").asText() : null;
        t.createdAt = t.updatedAt = Instant.now().toString();

        Map<String, Object> ev = new LinkedHashMap<>();
        ev.put("eventId", UUID.randomUUID().toString()); ev.put("eventType", "TransferInitiated"); ev.put("occurredAt", t.createdAt);
        ev.put("transferId", t.transferId); ev.put("sourceAccountId", t.sourceAccountId); ev.put("destinationAccountId", t.destinationAccountId);
        ev.put("amount", t.amount); ev.put("currency", t.currency); ev.put("reference", t.reference);

        // Record first so consumers can find the transfer, then publish. If Kafka is down: 503 and roll back.
        // (A real service would use a transactional outbox: Part 1 "event never published".)
        store.transferLedger.put(t.transferId, t.copy());
        // The PENDING row is written here: the Read Model Updater never sees TransferInitiated
        // (it is on the commands topic). Raised in the Part 3 review.
        store.transferView.put(t.transferId, t.copy());
        try {
            send("bux.transfers.commands", t.transferId, ev);
        } catch (Exception e) {
            store.transferLedger.remove(t.transferId);
            store.transferView.remove(t.transferId);
            return new Reply(503, error("EVENT_BUS_UNAVAILABLE", null));
        }

        Map<String, Object> created = transferJson(t);
        created.remove("updatedAt");
        created.remove("failureReason");
        if (key != null) store.idempotencyKeys.put(key, new SimStore.IdempotentResponse(fingerprint, 201, created));
        return new Reply(201, created);
    }

    private static String validate(JsonNode b) {
        for (String f : List.of("sourceAccountId", "destinationAccountId", "amount", "currency")) {
            if (!b.hasNonNull(f) || !b.get(f).isTextual() || b.get(f).asText().isBlank()) return f + " is required";
        }
        String amount = b.get("amount").asText();
        if (!AMOUNT.matcher(amount).matches() || new BigDecimal(amount).signum() <= 0) return "amount must be > 0 with at most 2 decimals";
        if (!CURRENCY.matcher(b.get("currency").asText()).matches()) return "currency must be ISO 4217";
        if (b.hasNonNull("reference") && b.get("reference").asText().length() > 255) return "reference max 255 chars";
        return null;
    }

    private void send(String topic, String key, Object event) throws Exception {
        producer.send(new ProducerRecord<>(topic, key, JSON.writeValueAsString(event))).get();
    }

    private static Map<String, Object> transferJson(SimStore.Transfer t) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("transferId", t.transferId); out.put("status", t.status); out.put("sourceAccountId", t.sourceAccountId);
        out.put("destinationAccountId", t.destinationAccountId); out.put("amount", t.amount); out.put("currency", t.currency);
        out.put("reference", t.reference); out.put("createdAt", t.createdAt); out.put("updatedAt", t.updatedAt);
        out.put("failureReason", t.failureReason);
        return out;
    }

    private static Reply page(List<Object> rows, Map<String, String> q) {
        int page, size;
        try {
            page = Integer.parseInt(q.getOrDefault("page", "1"));
            size = Integer.parseInt(q.getOrDefault("pageSize", "20"));
        } catch (NumberFormatException e) {
            return new Reply(400, error("INVALID_PAGINATION", null));
        }
        if (page < 1 || size < 1 || size > 100) return new Reply(400, error("INVALID_PAGINATION", null));
        int from = Math.min((page - 1) * size, rows.size());
        return new Reply(200, Map.of("data", rows.subList(from, Math.min(from + size, rows.size())),
                "pagination", Map.of("page", page, "pageSize", size, "totalCount", rows.size())));
    }

    private static boolean inRange(String timestamp, Map<String, String> q) {
        String day = timestamp.substring(0, 10);
        return (q.get("from") == null || day.compareTo(q.get("from")) >= 0) && (q.get("to") == null || day.compareTo(q.get("to")) <= 0);
    }

    private static Matcher match(String regex, String path) {
        Matcher m = Pattern.compile("^" + regex + "$").matcher(path);
        return m.matches() ? m : null;
    }

    private static JsonNode body(HttpExchange ex) throws IOException {
        return JSON.readTree(ex.getRequestBody());
    }

    private static Map<String, String> query(HttpExchange ex) {
        Map<String, String> out = new HashMap<>();
        String raw = ex.getRequestURI().getRawQuery();
        if (raw == null) return out;
        for (String pair : raw.split("&")) {
            String[] kv = pair.split("=", 2);
            out.put(URLDecoder.decode(kv[0], StandardCharsets.UTF_8), kv.length > 1 ? URLDecoder.decode(kv[1], StandardCharsets.UTF_8) : "");
        }
        return out;
    }

    private static Map<String, Object> error(String code, String message) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("error", code);
        if (message != null) out.put("message", message);
        return out;
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
