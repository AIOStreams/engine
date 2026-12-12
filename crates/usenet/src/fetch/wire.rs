//! A session's connections: the work handed to them, their replies and their timers.

use super::*;

impl Session {
    /// Hands queued work to the provider's ready connections, and opens more when the
    /// work needs them.
    pub(super) fn dispatch(&mut self, p: usize) {
        let now = self.now;
        let depth = self.providers[p].depth();
        let mut i = 0;
        'links: while self.providers[p].queued() > 0
            && let Some(&conn) = self.providers[p].conns.get(i)
        {
            i += 1;
            loop {
                let link = &self.links[&conn];
                if link.state != State::Ready || link.sent.len() >= depth {
                    break;
                }
                let Some((flight_id, class)) = self.providers[p].next() else {
                    break 'links;
                };
                if !self.send(p, conn, flight_id, class) {
                    self.providers[p].queue_front(flight_id, class, now);
                    self.blocked = true;
                    break 'links;
                }
            }
        }
        for _ in 0..self.providers[p].dials_wanted(now) {
            self.dial(p);
        }
    }

    /// Puts a flight's command on a connection; false when memory or the download cap
    /// says wait.
    pub(super) fn send(&mut self, p: usize, conn: u64, flight_id: FlightId, class: Priority) -> bool {
        let flight = &self.flights[&flight_id];
        if let Some(ask @ (Ask::Stat | Ask::Date)) = flight.ask {
            let command = match ask {
                Ask::Date => Command::Date { tag: flight_id },
                _ => Command::Stat {
                    tag: flight_id,
                    id: flight.id.clone(),
                },
            };
            let link = self.links.get_mut(&conn).expect("ready link");
            link.start(self.now);
            let idle = class == Priority::Idle;
            link.conn.send(command);
            link.sent.push_back(Sent { flight: Some(flight_id), body: false, idle });
            link.keepalive_sent = false;
            self.providers[p].started(idle, self.now);
            let flight = self.flights.get_mut(&flight_id).expect("sent flight");
            flight.place = Place::OnWire(conn);
            flight.sent_at = self.now;
            self.flush(conn);
            return true;
        }
        if self.downloads >= self.max_downloads {
            return false;
        }
        let size = flight.keep.bytes().unwrap_or_else(|| reserved(flight.bytes));
        let out = loop {
            if let Some(out) = self.memory.try_take(size) {
                break out;
            }
            if !self.ram.evict_one() {
                return false;
            }
        };
        let command = Command::Body {
            tag: flight_id,
            id: flight.id.clone(),
            out,
            keep: flight.keep,
            expected: Expected {
                part: flight.part,
                begin: flight.begin,
            },
        };
        let idle = class == Priority::Idle;
        let link = self.links.get_mut(&conn).expect("ready link");
        link.start(self.now);
        link.conn.send(command);
        link.sent.push_back(Sent { flight: Some(flight_id), body: true, idle });
        link.keepalive_sent = false;
        self.providers[p].started(idle, self.now);
        self.downloads += 1;
        let flight = self.flights.get_mut(&flight_id).expect("sent flight");
        flight.place = Place::OnWire(conn);
        flight.sent_at = self.now;
        self.flush(conn);
        true
    }

    pub(super) fn flush(&mut self, conn: u64) {
        if let Some(link) = self.links.get_mut(&conn)
            && link.conn.wants_send()
            && !link.flush_queued
        {
            link.flush_queued = true;
            self.actions.push_back(Action::Flush(conn));
        }
    }

    pub(super) fn dial(&mut self, p: usize) {
        let now = self.now;
        let taken: Vec<usize> = self.providers[p].conns.iter().map(|c| self.links[c].slot).collect();
        let slot = self.providers[p].free_slot(&taken);
        let config = &self.providers[p].config;
        let credentials = config.user.clone().map(|u| (u, config.pass.clone().unwrap_or_default()));
        let tls = match config.tls.then(|| tls_client(config)) {
            None => None,
            Some(Ok(client)) => Some(client),
            Some(Err(why)) => {
                let provider = &mut self.providers[p];
                provider.dial_failed(&why, now);
                provider.failed(slot, &why, self.options.breaker_threshold, self.options.breaker_cooldown, now);
                return;
            }
        };
        let conn = self.id();
        self.links.insert(conn, Link::new(p, slot, Connection::new(tls, credentials), now));
        let provider = &mut self.providers[p];
        provider.conns.push(conn);
        if provider.addresses_fresh(now) {
            let addr = provider.addrs[provider.conns.len() % provider.addrs.len()];
            self.actions.push_back(Action::Connect { conn, addr });
            return;
        }
        provider.awaiting_address.push(conn);
        if provider.resolving.is_none() {
            let id = self.next_id + 1;
            self.next_id = id;
            let provider = &mut self.providers[p];
            provider.resolving = Some(id);
            self.resolving.insert(id, p);
            let (host, port) = (provider.config.host.clone(), provider.config.port);
            self.actions.push_back(Action::Resolve { id, host, port });
        }
    }

    pub fn resolved(&mut self, id: u64, addrs: Result<&[SocketAddr], &str>, now: Time) {
        self.now = now;
        let Some(p) = self.resolving.remove(&id) else {
            return;
        };
        let provider = &mut self.providers[p];
        provider.resolving = None;
        let waiting = std::mem::take(&mut provider.awaiting_address);
        let addrs: Vec<SocketAddr> = match addrs {
            Ok(addrs) => {
                provider.set_addresses(addrs, now);
                addrs.to_vec()
            }
            // The last addresses found most likely still work; they stay stale, so the
            // next dial looks again.
            Err(error) if !provider.addrs.is_empty() => {
                log::debug!("{}: looking up {} failed, dialing its last addresses: {error}", provider.config.name, provider.config.host);
                provider.addrs.clone()
            }
            Err(error) => {
                // One lookup failing is one failure, however many connections waited on it.
                let mut why = Some(format!("{}: {error}", provider.config.host));
                for conn in waiting {
                    self.drop_link(conn, why.take(), false);
                }
                return;
            }
        };
        for (i, conn) in waiting.into_iter().enumerate() {
            let addr = addrs[i % addrs.len()];
            self.actions.push_back(Action::Connect { conn, addr });
        }
    }

    pub fn connected(&mut self, conn: u64, now: Time) {
        self.now = now;
        let Some(link) = self.links.get_mut(&conn) else {
            return;
        };
        link.last_byte = now;
        link.conn.connected();
        self.after_io(conn);
    }

    /// The connection closed, or never opened; `error` when its socket failed.
    pub fn closed(&mut self, conn: u64, error: Option<&str>, now: Time) {
        self.now = now;
        let why = match (self.links.get(&conn).map(|l| l.state), error) {
            (Some(State::Dialing), Some(error)) => format!("could not connect: {error}"),
            (Some(State::Dialing), None) => "the server closed the connection before sign-in".into(),
            (Some(State::Ready), Some(error)) => format!("connection lost: {error}"),
            (Some(State::Ready), None) => "connection closed".into(),
            (None, _) => return,
        };
        self.drop_link(conn, Some(why), false);
    }

    pub fn receive_buf(&mut self, conn: u64) -> Option<&mut [u8]> {
        self.links.get_mut(&conn).map(|l| l.conn.receive_buf())
    }

    pub fn received(&mut self, conn: u64, n: usize, now: Time) {
        self.now = now;
        let Some(link) = self.links.get_mut(&conn) else {
            return;
        };
        link.last_byte = now;
        link.front_bytes += n as u64;
        if link.front_heard.is_none() && link.sent.front().is_some_and(|s| s.flight.is_some()) {
            link.front_heard = Some(now);
            let counters = &mut self.providers[link.provider].counters;
            counters.ttfb_ms += now.since(link.front_since).as_millis() as u64;
            counters.ttfb_samples += 1;
        }
        link.conn.received(n);
        self.after_io(conn);
    }

    pub fn send_buf(&self, conn: u64) -> &[u8] {
        self.links.get(&conn).map_or(&[], |l| l.conn.send_buf())
    }

    pub fn sent(&mut self, conn: u64, n: usize) {
        if let Some(link) = self.links.get_mut(&conn) {
            link.conn.sent(n);
            if !link.conn.wants_send() {
                link.flush_queued = false;
            }
        }
    }

    /// Handles what a connection reported, and flushes what it has to send.
    pub(super) fn after_io(&mut self, conn: u64) {
        while let Some(event) = self.links.get_mut(&conn).and_then(|l| l.conn.poll_event()) {
            let p = self.links[&conn].provider;
            match event {
                Wire::Ready => {
                    let link = self.links.get_mut(&conn).expect("ready link");
                    link.state = State::Ready;
                    link.last_work = self.now;
                    let took = self.now.since(link.opened);
                    self.providers[p].signed_in(took, self.now);
                    self.dirty[p] = true;
                    // A replacement signing in may let more close.
                    if !self.hurried.is_empty() {
                        self.close_abandoned();
                    }
                }
                Wire::Refused(refusal) => {
                    self.refused(conn, p, refusal);
                    return;
                }
                Wire::Reply { tag, reply } => self.on_reply(conn, p, tag, reply),
                Wire::Broken(why) => {
                    self.drop_link(conn, Some(why), false);
                    return;
                }
            }
        }
        self.flush(conn);
    }

    pub(super) fn refused(&mut self, conn: u64, p: usize, refusal: Refusal) {
        let now = self.now;
        let open = self.providers[p].conns.len() - 1;
        let slot = self.links[&conn].slot;
        // Some servers answer their connection limit with a bare 502 too.
        let refusal = match refusal {
            Refusal::Denied(line) if self.has_ready(&self.providers[p]) => Refusal::Limit(line),
            other => other,
        };
        let why = refusal.to_string();
        self.providers[p].dial_failed(&why, now);
        match refusal {
            Refusal::Limit(_) if self.providers[p].still_counts_closed(now) => self.providers[p].slow_to_release(now),
            Refusal::Limit(_) => self.providers[p].limit_reached(open, now),
            Refusal::Denied(_) => self.providers[p].cool_down(&why, now),
            Refusal::Credentials(_) => self.providers[p].sign_in_refused(&why, now),
            Refusal::Other(_) => {
                let options = &self.options;
                self.providers[p].failed(slot, &why, options.breaker_threshold, options.breaker_cooldown, now);
            }
        }
        self.drop_link(conn, None, true);
        // Work can't wait on a provider that won't sign in.
        if self.providers[p].auth_blocked(now) {
            for flight in self.providers[p].drain() {
                if let Some(f) = self.flights.get_mut(&flight) {
                    f.unanswered(p, why.clone());
                }
                self.fail_over(flight, false);
            }
        }
    }

    pub(super) fn on_reply(&mut self, conn: u64, p: usize, tag: u64, reply: Reply) {
        let now = self.now;
        let link = self.links.get_mut(&conn).expect("replying link");
        let slot = link.slot;
        let Some(sent) = link.sent.pop_front() else {
            return;
        };
        debug_assert_eq!(sent.flight.unwrap_or(tag), tag);
        link.next_front(now);
        if sent.flight.is_some() {
            link.last_work = now;
        }
        let provider = &mut self.providers[p];
        if !matches!(reply, Reply::Status(..)) {
            provider.answered(slot);
        }
        if sent.flight.is_some() {
            provider.finished(sent.idle, now);
        }
        if sent.body {
            self.downloads -= 1;
        }
        self.dirty[p] = true;
        let Some(flight_id) = sent.flight else {
            return;
        };
        let (release, took, ask) = match self.flights.get(&flight_id) {
            Some(f) => (f.release, now.since(f.sent_at), f.ask),
            None => (None, Duration::ZERO, None),
        };
        if ask.is_some() {
            self.probe_reply(p, flight_id, reply);
            return;
        }
        match reply {
            Reply::Article(Ok(article)) => {
                let provider = &mut self.providers[p];
                provider.transfer_ok(article.size, took);
                provider.counters.articles += 1;
                provider.counters.bytes += article.size;
                provider.counters.fetch_ms += took.as_millis() as u64;
                provider.counters.zeroed += u64::from(article.is_zeroed());
                if let Some(release) = release {
                    self.affinity.record(release, p, Outcome::Served, now);
                }
                self.deliver(flight_id, article, true);
            }
            Reply::Article(Err(error)) => {
                log::debug!("{}: article {tag} undecodable: {error}", self.providers[p].config.name);
                self.providers[p].counters.undecodable += 1;
                if let Some(release) = release {
                    self.affinity.record(release, p, Outcome::Missed, now);
                }
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.undecodable.get_or_insert(error);
                    f.answered(p);
                }
                self.fail_over(flight_id, false);
            }
            Reply::Missing => {
                let provider = &mut self.providers[p];
                provider.answered_missing();
                provider.counters.missing += 1;
                if let Some(release) = release {
                    self.affinity.record(release, p, Outcome::Missed, now);
                }
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.missing = true;
                    f.answered(p);
                }
                self.fail_over(flight_id, false);
            }
            Reply::Present | Reply::Status(..) => {
                let why = match reply {
                    Reply::Status(code, line) => {
                        let refusal = Refusal::classify(code, &line, false);
                        if let Refusal::Limit(_) | Refusal::Denied(_) = refusal {
                            let open = self.providers[p].conns.len();
                            self.providers[p].limit_reached(open, now);
                        } else {
                            let options = &self.options;
                            self.providers[p].failed(slot, &line, options.breaker_threshold, options.breaker_cooldown, now);
                        }
                        format!("{}: {line}", self.providers[p].config.name)
                    }
                    _ => format!("{}: unexpected reply", self.providers[p].config.name),
                };
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.unanswered(p, why);
                }
                self.fail_over(flight_id, false);
            }
        }
    }

    /// A probe's answer from provider `p`: settled when it has the article, else on to the
    /// next provider.
    pub(super) fn probe_reply(&mut self, p: usize, flight_id: FlightId, reply: Reply) {
        if self.abandoned.contains(&flight_id) {
            self.forget(flight_id);
            return;
        }
        match reply {
            // An article that fails its checks is still there.
            Reply::Present | Reply::Article(_) => self.settle_probe(flight_id, Probed::Present(p)),
            Reply::Missing => {
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.missing = true;
                    f.answered(p);
                }
                self.fail_over(flight_id, false);
            }
            Reply::Status(_, line) => {
                let why = format!("{}: {line}", self.providers[p].config.name);
                if let Some(f) = self.flights.get_mut(&flight_id) {
                    f.unanswered(p, why);
                }
                self.fail_over(flight_id, false);
            }
        }
    }

    /// Closes a connection and moves its work on. `why` counts as the provider failing;
    /// `quiet` closes without that, as for a refusal already counted.
    pub(super) fn drop_link(&mut self, conn: u64, why: Option<String>, quiet: bool) {
        let Some(link) = self.links.remove(&conn) else {
            return;
        };
        self.actions.push_back(Action::Close(conn));
        let now = self.now;
        let p = link.provider;
        let provider = &mut self.providers[p];
        provider.conns.retain(|c| *c != conn);
        provider.awaiting_address.retain(|c| *c != conn);
        if let Some(why) = &why
            && !quiet
        {
            if link.state == State::Dialing {
                provider.dial_failed(why, now);
            }
            let options = &self.options;
            if provider.failed(link.slot, why, options.breaker_threshold, options.breaker_cooldown, now) {
                // Tripped: queued work goes elsewhere.
                for flight in self.providers[p].drain() {
                    if let Some(f) = self.flights.get_mut(&flight) {
                        f.unanswered(p, why.clone());
                    }
                    self.fail_over(flight, false);
                }
            }
        }
        self.dirty[p] = true;
        let why = why.unwrap_or_else(|| "connection closed".into());
        // The work wasn't the article's fault: the same provider gets it again, unless
        // the provider is resting.
        let again = !self.providers[p].tripped(now);
        for sent in link.sent {
            if sent.flight.is_some() {
                self.providers[p].finished(sent.idle, now);
            }
            if sent.body {
                self.downloads -= 1;
            }
            let Some(flight_id) = sent.flight else {
                continue;
            };
            if let Some(f) = self.flights.get_mut(&flight_id) {
                f.unanswered(p, format!("{}: {why}", self.providers[p].config.name));
            }
            self.fail_over(flight_id, again);
        }
    }

    /// When the next timer is due; `None` while none is set.
    pub fn deadline(&self) -> Option<Time> {
        let links = self.links.values().map(|l| l.deadline(&self.options).0);
        let providers = self.providers.iter().flat_map(|p| {
            let waiting = p.oldest_queued().filter(|_| !self.has_ready(p)).map(|oldest| oldest + self.options.queue_timeout);
            p.next_timer(self.now).into_iter().chain(waiting)
        });
        let trim = (!self.trimmed).then(|| self.last_asked + self.options.idle_trim);
        links.chain(providers).chain(trim).min()
    }

    pub(super) fn has_ready(&self, provider: &Provider) -> bool {
        provider.conns.iter().any(|c| self.links[c].state == State::Ready)
    }

    pub fn tick(&mut self, now: Time) {
        self.now = now;
        for provider in &mut self.providers {
            provider.tick(now);
        }
        if !self.trimmed && now >= self.last_asked + self.options.idle_trim {
            self.trimmed = true;
            self.ram.clear();
            self.memory.trim();
        }
        let expired: Vec<(u64, Expiry)> = self
            .links
            .iter()
            .filter_map(|(&c, l)| {
                let (at, why) = l.deadline(&self.options);
                (at <= now).then_some((c, why))
            })
            .collect();
        for (conn, expiry) in expired {
            match expiry {
                Expiry::DialTimeout => self.drop_link(conn, Some("timed out connecting".into()), false),
                Expiry::Timeout => self.timed_out(conn),
                Expiry::Keepalive => {
                    let tag = self.id();
                    let link = self.links.get_mut(&conn).expect("expired link");
                    link.keepalive_sent = true;
                    link.start(now);
                    link.conn.send(Command::Stat { tag, id: KEEPALIVE_ID.into() });
                    link.sent.push_back(Sent { flight: None, body: false, idle: false });
                    self.flush(conn);
                }
                Expiry::Idle => self.drop_link(conn, None, true),
            }
        }
        for p in 0..self.providers.len() {
            if self.has_ready(&self.providers[p]) {
                continue;
            }
            let before = now.saturating_sub(self.options.queue_timeout);
            for flight in self.providers[p].waited_since(before) {
                self.providers[p].unqueue(flight);
                if let Some(f) = self.flights.get_mut(&flight) {
                    let name = &self.providers[p].config.name;
                    let why = self.providers[p].last_dial_error.clone().unwrap_or_else(|| "no connection".into());
                    f.unanswered(p, format!("{name}: {why}"));
                }
                self.fail_over(flight, false);
            }
        }
        // Memory or download slots may have come back since work last waited for them.
        self.dirty.iter_mut().for_each(|d| *d = true);
    }

    /// A command's reply didn't come in time: the connection is closed, since what is
    /// left of the reply can't be told from the next one.
    pub(super) fn timed_out(&mut self, conn: u64) {
        let Some(link) = self.links.get(&conn) else {
            return;
        };
        let front = link.sent.front().copied();
        let p = link.provider;
        log::debug!("{}: no reply in time; closing the connection", self.providers[p].config.name);
        if let Some(Sent { flight: Some(flight), .. }) = front
            && let Some(f) = self.flights.get_mut(&flight)
        {
            f.timed_out = true;
        }
        match front {
            Some(Sent { flight: None, .. }) => self.drop_link(conn, None, true),
            _ => self.drop_link(conn, Some("timed out".into()), false),
        }
    }
}
