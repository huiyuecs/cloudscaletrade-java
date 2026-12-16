package com.cloudscaletrade;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import io.micrometer.core.instrument.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;

/** Local, single-instance drill. Pause keeps polls/heartbeats running; it does not stop the API. */
@Service
@ConditionalOnProperty(name="app.consumer-drill-enabled",havingValue="true")
public class ConsumerDrill implements DisposableBean {
    private final KafkaListenerEndpointRegistry listeners;
    private final JdbcTemplate db;
    private final Admin admin;
    private volatile double lag=Double.NaN;
    private volatile long sampledAt;
    public ConsumerDrill(KafkaListenerEndpointRegistry listeners,JdbcTemplate db,KafkaAdmin kafka,MeterRegistry meters) {
        this.listeners=listeners; this.db=db; this.admin=Admin.create(kafka.getConfigurationProperties());
        Gauge.builder("trading.consumer.lag",this,d->d.freshLag()).tag("group","order-validation").register(meters);
        Gauge.builder("trading.consumer.paused",this,d->d.container().isContainerPaused()?1:0).tag("group","order-validation").register(meters);
    }
    private org.springframework.kafka.listener.MessageListenerContainer container() {
        var c=listeners.getListenerContainer("order-validation");
        if(c==null) throw new TradingException(HttpStatus.SERVICE_UNAVAILABLE,"Validation listener is not available");
        return c;
    }
    private double freshLag() { return System.currentTimeMillis()-sampledAt<15000?lag:Double.NaN; }
    public Map<String,Object> status() {
        var c=container();
        var out=new LinkedHashMap<String,Object>();
        out.put("group","order-validation"); out.put("running",c.isRunning());
        out.put("pauseRequested",c.isPauseRequested()); out.put("paused",c.isContainerPaused());
        double value=freshLag(); out.put("lag",Double.isNaN(value)?null:(long)value);
        out.put("lagAvailable",!Double.isNaN(value)); out.put("lagSampledAt",sampledAt);
        out.put("pendingOrders",db.queryForObject("SELECT count(*) FROM orders WHERE status IN ('SUBMITTED','VALIDATED','EXECUTED')",Long.class));
        out.put("oldestPendingSeconds",db.queryForObject("SELECT coalesce(extract(epoch FROM now()-min(created_at)),0) FROM orders WHERE status IN ('SUBMITTED','VALIDATED','EXECUTED')",Double.class));
        out.put("audit",db.queryForList("SELECT id,actor_id,action,reason,created_at FROM consumer_drill_audit ORDER BY id DESC LIMIT 30"));
        return out;
    }
    public synchronized Map<String,Object> change(UUID actor,String action,String reason) {
        var c=container();
        if(!c.isRunning()) throw new TradingException(HttpStatus.CONFLICT,"Validation listener is not running");
        // Persist intent before changing runtime state. status distinguishes request from acknowledgement.
        db.update("INSERT INTO consumer_drill_audit(actor_id,action,reason) VALUES (?,?,?)",actor,action,reason);
        if(action.equals("PAUSE")) c.pause(); else c.resume();
        LoggerFactory.getLogger(getClass()).info("consumer_control group=order-validation action={} actor_id={} reason={}",action,actor,reason.replaceAll("[\\r\\n]"," "));
        return status();
    }
    @Scheduled(fixedDelay=3000)
    public void sampleLag() {
        try {
            var names=admin.describeTopics(List.of("orders.submitted")).allTopicNames().get(2,TimeUnit.SECONDS);
            Map<TopicPartition,OffsetSpec> requested=new HashMap<>();
            for(var p:names.get("orders.submitted").partitions()) requested.put(new TopicPartition("orders.submitted",p.partition()),OffsetSpec.latest());
            var ends=admin.listOffsets(requested).all().get(2,TimeUnit.SECONDS);
            var offsets=admin.listConsumerGroupOffsets("order-validation").partitionsToOffsetAndMetadata().get(2,TimeUnit.SECONDS);
            lag=ends.entrySet().stream().mapToLong(e->Math.max(0,e.getValue().offset()-(offsets.get(e.getKey())==null?0:offsets.get(e.getKey()).offset()))).sum();
            sampledAt=System.currentTimeMillis();
        } catch(Exception e) {
            lag=Double.NaN;
            if(e instanceof InterruptedException) Thread.currentThread().interrupt();
            LoggerFactory.getLogger(getClass()).warn("consumer_lag_unavailable group=order-validation cause={}",e.getClass().getSimpleName());
        }
    }
    @Override public void destroy() { admin.close(Duration.ofSeconds(2)); }
}
