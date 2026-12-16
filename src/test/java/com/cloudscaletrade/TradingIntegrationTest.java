package com.cloudscaletrade;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.*;
@org.springframework.test.context.TestPropertySource(properties="app.consumer-drill-enabled=true")
@org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability
@Testcontainers
class TradingIntegrationTest extends TradingScenarios {
    @org.springframework.beans.factory.annotation.Autowired ConsumerDrill drill;
    @org.springframework.beans.factory.annotation.Autowired ConsistencyVerifier verifier;

    @org.junit.jupiter.api.Test
    void pausedConsumerAccumulatesLagThenRecoversWithoutFinancialDuplicates() throws Exception {
        String path="/api/admin/consumer-drill";
        var trader=session(userId,"TRADER");
        var admin=session(userId,"ADMIN");
        var pause=java.util.Map.of("action","PAUSE","reason","Controlled consumer backlog drill");
        org.assertj.core.api.Assertions.assertThat(http.postForEntity(path,new org.springframework.http.HttpEntity<>(pause,trader),String.class).getStatusCode().value()).isEqualTo(403);
        org.assertj.core.api.Assertions.assertThat(http.postForEntity(path,new org.springframework.http.HttpEntity<>(java.util.Map.of("action","PAUSE","reason","x"),admin),String.class).getStatusCode().value()).isEqualTo(400);
        var noCsrf=session(userId,"ADMIN"); noCsrf.remove("X-XSRF-TOKEN");
        org.assertj.core.api.Assertions.assertThat(http.postForEntity(path,new org.springframework.http.HttpEntity<>(pause,noCsrf),String.class).getStatusCode().value()).isEqualTo(403);
        var evidence=new java.util.LinkedHashMap<String,Object>();
        evidence.put("environment","Local Docker Kafka 4.0.2 + PostgreSQL 17, Spring Boot random-port HTTP integration test");
        evidence.put("recordedAt",java.time.Instant.now().toString());
        evidence.put("productionIncident",false);
        try {
            org.assertj.core.api.Assertions.assertThat(http.postForEntity(path,new org.springframework.http.HttpEntity<>(pause,admin),String.class).getStatusCode().value()).isEqualTo(200);
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(20)).untilAsserted(()->org.assertj.core.api.Assertions.assertThat(drill.status().get("paused")).isEqualTo(true));
            var ids=new java.util.ArrayList<java.util.UUID>();
            for(int i=0;i<3;i++) {
                trader.set("Idempotency-Key","drill-"+i);
                var response=http.postForEntity("/api/accounts/"+account+"/orders",new org.springframework.http.HttpEntity<>(new OrderRequest("AAPL",OrderRequest.Side.BUY,1),trader),OrderView.class);
                org.assertj.core.api.Assertions.assertThat(response.getStatusCode().value()).isEqualTo(202);
                ids.add(response.getBody().id());
            }
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30)).untilAsserted(()->{
                org.assertj.core.api.Assertions.assertThat(drill.status().get("lag")).isNotNull();
                org.assertj.core.api.Assertions.assertThat(((Number)drill.status().get("lag")).longValue()).isGreaterThanOrEqualTo(3);
            });
            evidence.put("paused",drill.status());
            evidence.put("orderIds",ids);
            for(var id:ids) org.assertj.core.api.Assertions.assertThat(orders.get(id).status()).isEqualTo("SUBMITTED");
            org.assertj.core.api.Assertions.assertThat(verifier.verify(account).get("passed")).isEqualTo(false);
            org.assertj.core.api.Assertions.assertThat(http.getForEntity("/actuator/health/liveness",String.class).getStatusCode().value()).isEqualTo(200);
            org.assertj.core.api.Assertions.assertThat(http.postForEntity(path,new org.springframework.http.HttpEntity<>(java.util.Map.of("action","RESUME","reason","Backlog diagnosed; restore validation"),admin),String.class).getStatusCode().value()).isEqualTo(200);
            for(var id:ids) settled(id);
            for(int i=0;i<3;i++) org.assertj.core.api.Assertions.assertThat(buy("drill-"+i,1).id()).isEqualTo(ids.get(i));
            var event=db.queryForObject("SELECT payload FROM outbox WHERE account_id=? AND topic='orders.executed' LIMIT 1",String.class,account);
            pipeline.process("portfolio",event,account.toString());
            org.assertj.core.api.Assertions.assertThat(verifier.verify(account).get("passed")).isEqualTo(true);
            org.assertj.core.api.Assertions.assertThat(cash()).isEqualByComparingTo("400");
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30)).untilAsserted(()->org.assertj.core.api.Assertions.assertThat(((Number)drill.status().get("lag")).longValue()).isZero());
            String metrics=http.getForObject("/actuator/prometheus",String.class);
            org.assertj.core.api.Assertions.assertThat(metrics).contains("trading_consumer_lag", "trading_consumer_paused", "trading_orders_pending", "trading_orders_oldest_seconds");
            evidence.put("recovered",drill.status());
            evidence.put("consistency",verifier.verify(account));
            evidence.put("authorizationAndCsrf","TRADER denied; missing CSRF denied; invalid reason denied");
            java.nio.file.Files.createDirectories(java.nio.file.Path.of("reports"));
            new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules().writerWithDefaultPrettyPrinter().writeValue(new java.io.File("reports/consumer-drill-verification.json"),evidence);
            db.update("UPDATE accounts SET cash=cash+1 WHERE id=?",account);
            org.assertj.core.api.Assertions.assertThat(verifier.verify(account).get("passed")).isEqualTo(false);
            db.update("UPDATE accounts SET cash=cash-1 WHERE id=?",account);
        } finally { drill.change(userId,"RESUME","Always restore consumer after integration test"); }
    }

    @org.springframework.boot.test.web.server.LocalServerPort int port;
    @org.junit.jupiter.api.Test
    void commandLineDrillRunsAgainstRealHttpKafkaAndPostgres() throws Exception {
        db.update("UPDATE app_users SET role='ADMIN' WHERE id=?",userId);
        var command=new ProcessBuilder("python3","scripts/consumer_drill.py","--hold-seconds","35");
        command.environment().put("API_URL","http://127.0.0.1:"+port);
        command.environment().put("CST_EMAIL",email);
        command.environment().put("CST_PASSWORD",PASSWORD);
        command.redirectErrorStream(true);
        command.redirectOutput(java.nio.file.Path.of("target/consumer-drill-script.log").toFile());
        var process=command.start();
        try {
            org.assertj.core.api.Assertions.assertThat(process.waitFor(150,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            org.assertj.core.api.Assertions.assertThat(process.exitValue()).as(java.nio.file.Files.readString(java.nio.file.Path.of("target/consumer-drill-script.log"))).isZero();
        } finally {
            if(process.isAlive()) process.destroyForcibly();
            drill.change(userId,"RESUME","Always restore consumer after CLI test");
        }
    }

    @Container static PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:17-alpine");
    @Container static KafkaContainer kafka=new KafkaContainer("apache/kafka:4.0.2");
    // Stop consumers and the relay before Testcontainers removes their dependencies.
    @org.junit.jupiter.api.AfterAll
    static void stopWorkers(@org.springframework.beans.factory.annotation.Autowired
            org.springframework.kafka.config.KafkaListenerEndpointRegistry listeners,
            @org.springframework.beans.factory.annotation.Autowired
            org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler scheduler) {
        listeners.stop();
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(20);
        scheduler.shutdown();
    }
    @DynamicPropertySource static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url",postgres::getJdbcUrl);
        r.add("spring.datasource.username",postgres::getUsername);
        r.add("spring.datasource.password",postgres::getPassword);
        r.add("spring.kafka.bootstrap-servers",kafka::getBootstrapServers);
    }
}
