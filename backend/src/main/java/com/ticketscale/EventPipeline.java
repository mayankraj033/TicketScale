package com.ticketscale;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
@Component
public class EventPipeline {
 static final String TOPIC="ticketscale.booking.events.v1";
 record Pending(UUID id,UUID reservationId,String payload){}
 private final JdbcTemplate db;private final KafkaTemplate<String,String> kafka;private final ObjectMapper json;private final MeterRegistry metrics;
 EventPipeline(JdbcTemplate db,KafkaTemplate<String,String> kafka,ObjectMapper json,MeterRegistry metrics){this.db=db;this.kafka=kafka;this.json=json;this.metrics=metrics;}
 @Bean NewTopic bookingTopic(){return TopicBuilder.name(TOPIC).partitions(3).replicas(1).build();}
 @Scheduled(fixedDelay=1000) @Transactional public void publish(){var batch=db.query("SELECT id,reservation_id,payload FROM outbox WHERE published_at IS NULL ORDER BY created_at,id LIMIT 10 FOR UPDATE SKIP LOCKED",(r,i)->new Pending(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getString(3)));for(var p:batch){try{kafka.send(TOPIC,p.reservationId().toString(),p.payload()).get(8,TimeUnit.SECONDS);db.update("UPDATE outbox SET published_at=clock_timestamp() WHERE id=?",p.id());metrics.counter("ticketscale.events.published").increment();}catch(InterruptedException e){Thread.currentThread().interrupt();return;}catch(Exception e){metrics.counter("ticketscale.events.publish.failures").increment();return;}}}
 @KafkaListener(topics=TOPIC) @Transactional public void consume(String payload)throws Exception{var a=json.readValue(payload,BookingService.Activity.class);int inserted=db.update("INSERT INTO booking_activity(id,reservation_id,event_type,event_id,occurred_at,total) VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",a.id(),a.reservationId(),a.type(),a.eventId(),Timestamp.from(Instant.parse(a.occurredAt())),a.total());if(inserted==1)metrics.counter("ticketscale.events.consumed").increment();}
}
