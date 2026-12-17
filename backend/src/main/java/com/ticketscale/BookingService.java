package com.ticketscale;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
@Service
public class BookingService {
 record Event(String id,String title,String category,String genre,String venue,String date,int price,int rows,int columns,String description,String language,String duration){}
 record Seat(String id,int row,int number,String state,boolean mine){}
 record Hold(UUID id,String event,List<String> seats,int total,long expiresAt,String status){}
 record Summary(int available,int held,int booked){}
 record Listing(Event event,Summary summary){}
 record Activity(UUID id,UUID reservationId,String type,String eventId,String occurredAt,int total){}
 private final JdbcTemplate db;private final ObjectMapper json;private final MeterRegistry metrics;private final int ttl;
 BookingService(JdbcTemplate db,ObjectMapper json,MeterRegistry metrics,@Value("${ticketscale.hold-seconds}") int ttl){this.db=db;this.json=json;this.metrics=metrics;this.ttl=ttl;}
 private Event eventRow(ResultSet r,int i)throws SQLException{return new Event(r.getString("id"),r.getString("title"),r.getString("category"),r.getString("genre"),r.getString("venue"),r.getTimestamp("starts_at").toInstant().toString(),r.getInt("price"),r.getInt("rows"),r.getInt("columns"),r.getString("description"),r.getString("language"),r.getString("duration"));}
 private Hold holdRow(ResultSet r,int i)throws SQLException{return new Hold(r.getObject("id",UUID.class),r.getString("event_id"),Arrays.asList((String[])r.getArray("seats").getArray()),r.getInt("total"),r.getTimestamp("expires_at").getTime(),r.getString("status"));}
 private ResponseStatusException error(HttpStatus status,String message){if(status==HttpStatus.CONFLICT)metrics.counter("ticketscale.booking.conflicts").increment();return new ResponseStatusException(status,message);}
 private Event lock(String event){var result=db.query("SELECT * FROM events WHERE id=? FOR UPDATE",this::eventRow,event);if(result.isEmpty())throw error(HttpStatus.NOT_FOUND,"Event not found");return result.getFirst();}
 private void emit(Hold h,String type){try{var a=new Activity(UUID.randomUUID(),h.id(),type,h.event(),Instant.now().toString(),h.total());db.update("INSERT INTO outbox(id,reservation_id,event_type,payload) VALUES(?,?,?,?)",a.id(),h.id(),type,json.writeValueAsString(a));}catch(Exception ex){throw new IllegalStateException("Unable to record outbox event",ex);}}
 private void expire(String event){var expired=db.query("UPDATE reservations SET status='EXPIRED' WHERE event_id=? AND status='HELD' AND expires_at<=clock_timestamp() RETURNING *",this::holdRow,event);for(var h:expired){db.update("UPDATE seats SET state='AVAILABLE', reservation_id=NULL WHERE reservation_id=? AND state='HELD'",h.id());emit(h,"HOLD_EXPIRED");}}
 @Transactional public List<Listing> listings(){var list=db.query("SELECT * FROM events ORDER BY starts_at",this::eventRow);return list.stream().map(e->new Listing(e,summary(e.id()))).toList();}
 private Summary summary(String event){return db.queryForObject("SELECT count(*) FILTER(WHERE s.state='AVAILABLE' OR (s.state='HELD' AND r.expires_at<=clock_timestamp())) AS a,count(*) FILTER(WHERE s.state='HELD' AND r.expires_at>clock_timestamp()) AS h,count(*) FILTER(WHERE s.state='BOOKED') AS b FROM seats s LEFT JOIN reservations r ON r.id=s.reservation_id WHERE s.event_id=?",(r,i)->new Summary(r.getInt("a"),r.getInt("h"),r.getInt("b")),event);}
 public List<Seat> seats(String event,String owner){return db.query("SELECT s.*, CASE WHEN s.state='HELD' AND r.expires_at<=clock_timestamp() THEN 'AVAILABLE' ELSE s.state END AS effective_state, r.owner FROM seats s LEFT JOIN reservations r ON r.id=s.reservation_id WHERE s.event_id=? ORDER BY row_no,seat_no",(r,i)->new Seat(r.getString("seat_id"),r.getInt("row_no"),r.getInt("seat_no"),r.getString("effective_state"),"HELD".equals(r.getString("effective_state"))&&owner.equals(r.getString("owner"))),event);}
 @Transactional public Hold hold(String event,List<String> requested,String owner,String key){
  if(event==null||requested==null||requested.isEmpty()||requested.size()>6||requested.stream().anyMatch(s->s==null||!s.matches("[A-Z][1-9][0-9]?"))||new HashSet<>(requested).size()!=requested.size()||key==null||!key.matches("[A-Za-z0-9_-]{16,100}"))throw error(HttpStatus.BAD_REQUEST,"Choose 1–6 distinct seats and a valid idempotency key");
  var ids=requested.stream().sorted().toList();
  // Serialise key reuse across event IDs, then serialize writes per event in PostgreSQL.
  db.query("SELECT pg_advisory_xact_lock(hashtextextended(?,0))",(r,i)->0,owner+":"+key);
  var e=lock(event);expire(event);
  var existing=db.query("SELECT * FROM reservations WHERE owner=? AND idem_key=?",this::holdRow,owner,key);
  if(!existing.isEmpty()){var h=existing.getFirst();if(!h.event().equals(event)||!h.seats().equals(ids))throw error(HttpStatus.CONFLICT,"Idempotency key already used");return h;}
  var states=db.query("SELECT seat_id,state FROM seats WHERE event_id=? AND seat_id=ANY(?)",ps->{ps.setString(1,event);ps.setArray(2,ps.getConnection().createArrayOf("text",ids.toArray()));},(r,i)->r.getString("state"));
  if(states.size()!=ids.size())throw error(HttpStatus.BAD_REQUEST,"Invalid seat");if(states.stream().anyMatch(s->!s.equals("AVAILABLE")))throw error(HttpStatus.CONFLICT,"One or more seats are no longer available");
  UUID id=UUID.randomUUID();int total=e.price()*ids.size();
  db.update(c->{var p=c.prepareStatement("INSERT INTO reservations(id,event_id,owner,idem_key,seats,total,expires_at,status) VALUES(?,?,?,?,?,?,clock_timestamp()+make_interval(secs=>?),'HELD')");p.setObject(1,id);p.setString(2,event);p.setString(3,owner);p.setString(4,key);p.setArray(5,c.createArrayOf("text",ids.toArray()));p.setInt(6,total);p.setInt(7,ttl);return p;});
  for(String seat:ids)db.update("UPDATE seats SET state='HELD', reservation_id=? WHERE event_id=? AND seat_id=?",id,event,seat);
  var h=owned(id,owner);emit(h,"SEATS_HELD");metrics.counter("ticketscale.holds.created").increment();return h;
 }
 private Hold owned(UUID id,String owner){var result=db.query("SELECT * FROM reservations WHERE id=? AND owner=?",this::holdRow,id,owner);if(result.isEmpty())throw error(HttpStatus.NOT_FOUND,"Reservation not found");return result.getFirst();}
 @Transactional public Hold get(UUID id,String owner){var h=owned(id,owner);lock(h.event());expire(h.event());return owned(id,owner);}
 @Transactional public Hold confirm(UUID id,String owner,boolean fail){var h=owned(id,owner);lock(h.event());expire(h.event());h=owned(id,owner);if(h.status().equals("BOOKED"))return h;if(!h.status().equals("HELD"))throw error(HttpStatus.CONFLICT,"Reservation is no longer active");if(fail)throw error(HttpStatus.PAYMENT_REQUIRED,"Demo payment declined; seats remain held");db.update("UPDATE seats SET state='BOOKED' WHERE reservation_id=? AND state='HELD'",id);db.update("UPDATE reservations SET status='BOOKED' WHERE id=?",id);h=owned(id,owner);emit(h,"BOOKING_CONFIRMED");metrics.counter("ticketscale.bookings.confirmed").increment();return h;}
 @Transactional public Hold cancel(UUID id,String owner){var h=owned(id,owner);lock(h.event());expire(h.event());h=owned(id,owner);if(h.status().equals("BOOKED"))throw error(HttpStatus.CONFLICT,"Confirmed booking cannot be released");if(!h.status().equals("HELD"))return h;db.update("UPDATE seats SET state='AVAILABLE',reservation_id=NULL WHERE reservation_id=?",id);db.update("UPDATE reservations SET status='CANCELLED' WHERE id=?",id);h=owned(id,owner);emit(h,"HOLD_CANCELLED");return h;}
 @Scheduled(fixedDelay=5000) @Transactional public void sweep(){for(String id:db.queryForList("SELECT id FROM events ORDER BY id",String.class)){lock(id);expire(id);}}
 public Map<String,Object> stats(){var activity=db.query("SELECT event_type,count(*) AS n FROM booking_activity GROUP BY event_type ORDER BY event_type",(r,i)->Map.of("type",r.getString("event_type"),"count",r.getLong("n")));var recent=db.query("SELECT * FROM booking_activity ORDER BY occurred_at DESC LIMIT 12",(r,i)->Map.of("type",r.getString("event_type"),"event",r.getString("event_id"),"time",r.getTimestamp("occurred_at").toInstant().toString()));return Map.of("inventory",listings(),"activity",activity,"recent",recent,"pendingEvents",db.queryForObject("SELECT count(*) FROM outbox WHERE published_at IS NULL",Long.class));}
}
