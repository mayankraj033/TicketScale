CREATE TABLE events(id text PRIMARY KEY, title text NOT NULL, category text NOT NULL, genre text NOT NULL, venue text NOT NULL, starts_at timestamptz NOT NULL, price integer NOT NULL CHECK(price>0), rows integer NOT NULL, columns integer NOT NULL, description text NOT NULL, language text NOT NULL, duration text NOT NULL);
CREATE TABLE reservations(id uuid PRIMARY KEY, event_id text NOT NULL REFERENCES events(id), owner text NOT NULL, idem_key text NOT NULL, seats text[] NOT NULL, total integer NOT NULL, expires_at timestamptz NOT NULL, status text NOT NULL CHECK(status IN ('HELD','BOOKED','EXPIRED','CANCELLED')), UNIQUE(owner,idem_key));
CREATE TABLE seats(event_id text NOT NULL REFERENCES events(id), seat_id text NOT NULL, row_no integer NOT NULL, seat_no integer NOT NULL, state text NOT NULL DEFAULT 'AVAILABLE' CHECK(state IN ('AVAILABLE','HELD','BOOKED')), reservation_id uuid REFERENCES reservations(id), PRIMARY KEY(event_id,seat_id), CHECK((state='AVAILABLE' AND reservation_id IS NULL) OR (state<>'AVAILABLE' AND reservation_id IS NOT NULL)));
CREATE INDEX reservations_expiry ON reservations(event_id,expires_at) WHERE status='HELD';
CREATE INDEX reservations_owner ON reservations(owner);
CREATE TABLE outbox(id uuid PRIMARY KEY, reservation_id uuid NOT NULL REFERENCES reservations(id), event_type text NOT NULL, payload text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz);
CREATE INDEX outbox_pending ON outbox(created_at) WHERE published_at IS NULL;
CREATE TABLE booking_activity(id uuid PRIMARY KEY, reservation_id uuid NOT NULL, event_type text NOT NULL, event_id text NOT NULL, occurred_at timestamptz NOT NULL, total integer NOT NULL);
INSERT INTO events VALUES
('city-dreams','City of Dreams','MOVIE','Bollywood drama','PVR Orion Mall, Rajajinagar','2027-02-13 19:00:00+05:30',260,8,12,'A fictional Hindi drama set against the backdrop of a bustling city.','Hindi · 2D','2h 28m'),
('midnight-mumbai','Midnight in Mumbai','MOVIE','Hindi thriller','Cinépolis, Nexus Shantiniketan','2027-02-14 21:30:00+05:30',320,8,12,'A late-night fictional thriller for your weekend movie plans.','Hindi · 2D','2h 12m'),
('lol-blr','LOL Bengaluru','COMEDY','Stand-up comedy','Indiranagar, Bengaluru','2027-02-18 19:30:00+05:30',699,9,12,'A fictional lineup of Bengaluru stand-up performers.','English · Hindi','90 min'),
('weekend-roast','Weekend Roast Live','COMEDY','Comedy special','Whitefield, Bengaluru','2027-02-21 18:00:00+05:30',899,9,12,'An evening of observational comedy and crowd work.','Hindi · English','105 min'),
('indie-beats','Indie Beats Night','CONCERT','Indie music','Phoenix Marketcity, Bengaluru','2027-02-25 19:30:00+05:30',1499,10,14,'A fictional live indie music showcase.','Live music','3h'),
('bollywood-bash','Bengaluru Bollywood Bash','CONCERT','Bollywood music','Jayamahal, Bengaluru','2027-02-28 18:30:00+05:30',1799,10,14,'A fictional evening of Bollywood music and dance.','Live music','3h 30m');
INSERT INTO seats(event_id,seat_id,row_no,seat_no) SELECT e.id,chr(65+r)||c,r,c FROM events e CROSS JOIN LATERAL generate_series(0,e.rows-1) AS rr(r) CROSS JOIN LATERAL generate_series(1,e.columns) AS cc(c);
