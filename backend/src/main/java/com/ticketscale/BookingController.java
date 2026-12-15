package com.ticketscale;
import java.util.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
@RestController @RequestMapping("/api")
class BookingController {
 record HoldRequest(String event,List<String> seats){}
 record PaymentRequest(String result){}
 private final BookingService booking;private final StringRedisTemplate redis;
 private static final DefaultRedisScript<Long> RATE_LIMIT=new DefaultRedisScript<>("local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],60) end; return n",Long.class);
 BookingController(BookingService booking,StringRedisTemplate redis){this.booking=booking;this.redis=redis;}
 private String owner(Jwt jwt){return jwt==null?"":jwt.getSubject();}
 private void limit(Jwt jwt){try{Long count=redis.execute(RATE_LIMIT,List.of("booking:rate:"+jwt.getSubject()));if(count!=null&&count>30)throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS,"Too many booking attempts; retry in a minute");}catch(org.springframework.data.redis.RedisConnectionFailureException e){throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"Booking rate limiter unavailable; retry shortly");}}
 @GetMapping("/events") Object events(){return booking.listings();}
 @GetMapping("/events/{id}/seats") Object seats(@PathVariable String id,@AuthenticationPrincipal Jwt jwt){return booking.seats(id,owner(jwt));}
 @PostMapping("/holds") Object hold(@RequestBody HoldRequest body,@RequestHeader("Idempotency-Key") String key,@AuthenticationPrincipal Jwt jwt){limit(jwt);return booking.hold(body.event(),body.seats(),owner(jwt),key);}
 @GetMapping("/holds/{id}") Object get(@PathVariable UUID id,@AuthenticationPrincipal Jwt jwt){return booking.get(id,owner(jwt));}
 @PostMapping("/holds/{id}/confirm") Object confirm(@PathVariable UUID id,@RequestBody PaymentRequest body,@AuthenticationPrincipal Jwt jwt){return booking.confirm(id,owner(jwt),"failure".equals(body.result()));}
 @PostMapping("/holds/{id}/cancel") Object cancel(@PathVariable UUID id,@AuthenticationPrincipal Jwt jwt){return booking.cancel(id,owner(jwt));}
 @GetMapping("/stats") Object stats(){return booking.stats();}
}
@RestControllerAdvice
class ApiErrors {
 @ExceptionHandler(ResponseStatusException.class) ResponseEntity<Map<String,String>> status(ResponseStatusException e){return ResponseEntity.status(e.getStatusCode()).body(Map.of("error",Objects.requireNonNullElse(e.getReason(),"Request failed")));}
}
