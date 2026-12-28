//! The requests that show and change how much clients may send and read. What a limit means stands in `quota`.
use super::{
    Answer, Call, Core, Out,
    access::Action,
    answer, change,
    change::Change,
    directory::Directory,
    quota::{Borrowed, Entity, Limits, Meter, News, Part, What, borrowed},
    rules::{PART, Refusal, bad},
    topics::twice,
};
use crate::protocol::{error::Error, messages::*, wire::Writer};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

/// The limits as the core knows them, and as everybody does: the last changes may not be on disk yet.
#[derive(Default)]
pub struct Book {
    pub now: Arc<Limits>,
    known: Arc<Limits>,
    /// What each of these changes sets.
    news: VecDeque<(u64, Vec<News>)>,
    /// The last change.
    pub changed: u64,
}

impl Book {
    pub fn apply(&mut self, list: &[change::Limit<'_>], entry: u64) {
        let list: Vec<News> = list.iter().flat_map(news).collect();
        Arc::make_mut(&mut self.now).change(list.clone());
        self.news.push_back((entry, list));
        self.changed = entry;
    }

    /// All of them, for a start of the server.
    pub fn write(&self, w: &mut Writer) {
        let all: Vec<_> = self.now.all().collect();
        let (mut list, mut size) = (Vec::new(), 0);
        for limits in all.chunk_by(|a, b| a.0 == b.0) {
            let named = |part| borrowed(part).into_iter().collect::<Vec<_>>();
            let (user, client) = (named(&limits[0].0.user), named(&limits[0].0.client));
            size += 64 + [&user, &client].into_iter().flatten().flatten().map(|name| name.len()).sum::<usize>();
            let rates = limits.iter().map(|(_, what, rate)| (*what as i8, rate.to_bits())).collect();
            list.push(change::Limit { user, client, rates });
            if size > PART {
                Change::Limits { list: std::mem::take(&mut list) }.write(w);
                size = 0;
            }
        }
        if !list.is_empty() {
            Change::Limits { list }.write(w);
        }
    }

    /// Tells everybody about the changes up to this one.
    pub fn publish(&mut self, change: u64, to: &Directory) {
        let mut new = false;
        while let Some((_, list)) = self.news.pop_front_if(|n| n.0 <= change) {
            new |= Arc::make_mut(&mut self.known).change(list);
        }
        if new {
            to.set_limits(self.known.clone());
        }
    }
}

/// What a change says about one entity, without what only a newer version of the server knows.
fn news<'a>(l: &'a change::Limit<'_>) -> impl Iterator<Item = News> + 'a {
    let part = |named: &[Option<&str>]| named.first().map(|n| n.map_or(Part::Default, |n| Part::Name(n.into())));
    let entity = Entity { user: part(&l.user), client: part(&l.client) };
    let rate = |bits: u64| (bits != 0).then(|| f64::from_bits(bits));
    l.rates.iter().filter_map(move |(what, bits)| Some((entity.clone(), What::from_number(*what)?, rate(*bits))))
}

/// The server holds no more of them, because each one takes memory, and nobody may need all of it.
const MOST: usize = 100_000;

const USER: &str = "user";
const CLIENT: &str = "client-id";
/// In Kafka the connections from one address can have a limit too.
const ADDRESS: &str = "ip";

/// Which entities a client wants to see. For each part: it is not asked for, or any name will do, or it has to be this one.
#[derive(Default)]
struct Filter<'a> {
    user: Option<Borrowed<'a>>,
    client: Option<Borrowed<'a>>,
    address: Option<Borrowed<'a>>,
    strict: bool,
}

impl<'a> Filter<'a> {
    fn read(r: &DescribeClientQuotasRequest<'a>) -> Result<Filter<'a>, Refusal> {
        let mut filter = Filter { strict: r.strict, ..Default::default() };
        for c in &r.components {
            let asked = match (c.match_type, c.r#match) {
                (0, Some(name)) => Some(Some(name)),
                (1, None) => Some(None),
                (2, None) => None,
                (0, None) => return bad("Whoever looks for one name has to say which."),
                (1 | 2, Some(_)) => return bad("Whoever looks for the default or for any name cannot name one."),
                (other, _) => return bad(format!("There is no match type {other}.")),
            };
            let part = match c.entity_type {
                USER => &mut filter.user,
                CLIENT => &mut filter.client,
                ADDRESS => &mut filter.address,
                "" => return bad("The entity type is empty."),
                other => return Err((Error::UnsupportedVersion, format!("There is no entity type {other}."))),
            };
            if part.replace(asked).is_some() {
                return bad(format!("Entity type {} cannot appear more than once in the filter.", c.entity_type));
            }
        }
        if filter.address.is_some() && (filter.user.is_some() || filter.client.is_some()) {
            return bad("An address cannot be combined with a user or a client.");
        }
        Ok(filter)
    }

    fn finds(&self, entity: &Entity) -> bool {
        let fits = |asked: &Option<Borrowed<'_>>, part: Borrowed<'_>| match asked {
            None => part.is_none() || !self.strict,
            Some(None) => part.is_some(),
            Some(name) => part == *name,
        };
        self.address.is_none()
            && fits(&self.user, borrowed(&entity.user))
            && fits(&self.client, borrowed(&entity.client))
    }
}

/// What somebody wants to change about one entity. It counts as a whole or not at all.
fn wanted<'a>(e: &alter_client_quotas_request::EntryData<'a>) -> Result<change::Limit<'a>, Refusal> {
    let (mut user, mut client) = (Vec::new(), Vec::new());
    for part in &e.entity {
        let kind = part.entity_type;
        let named = match kind {
            USER => &mut user,
            CLIENT => &mut client,
            ADDRESS => return bad("This server has no limits for addresses."),
            _ => return bad(format!("Unhandled client quota entity type: {kind}")),
        };
        if !named.is_empty() {
            return bad(format!("Invalid quota entity, duplicate entity entry for entity type {kind}"));
        }
        if part.entity_name == Some("") {
            return bad(format!("Empty {kind} not supported"));
        }
        named.push(part.entity_name);
    }
    if user.is_empty() && client.is_empty() {
        return bad("Invalid empty quota entity");
    }
    let mut rates: Vec<(i8, u64)> = Vec::new();
    for op in &e.ops {
        let (key, rate) = (op.key, op.value);
        let what = match What::from_name(key) {
            Some(what) => what,
            // Whatever is not there is easily taken away.
            None if op.remove => continue,
            None => return bad(format!("Invalid configuration key {key}")),
        };
        if rates.iter().any(|r| r.0 == what as i8) {
            return bad(format!("Duplicate quota key {key}"));
        }
        if !op.remove {
            let whole = matches!(what, What::Produce | What::Fetch);
            if rate.is_nan() || rate <= 0.0 {
                return bad(format!("Quota {key} must be greater than 0"));
            }
            if rate > if whole { i64::MAX as f64 } else { f64::MAX } {
                return bad(format!("Proposed value for {key} is too large."));
            }
            if whole && rate.fract() > 1e-6 {
                return bad(format!("{key} cannot be a fractional value."));
            }
        }
        rates.push((what as i8, if op.remove { 0 } else { rate.to_bits() }));
    }
    Ok(change::Limit { user, client, rates })
}

/// How many partitions the client of one request may still make or delete.
pub(super) struct Changes {
    limit: Option<(Arc<Mutex<Meter>>, f64)>,
    now: u64,
    /// The client knows an error for this. Any other one is served, and has to wait afterwards.
    strict: bool,
    wait: u64,
}

impl Changes {
    pub fn take(&mut self, count: usize) -> Result<(), Refusal> {
        let Some((meter, rate)) = &self.limit else { return Ok(()) };
        let mut meter = meter.lock().unwrap();
        // As in Kafka, whoever still has a part of one may have all it asks for, and pays for it afterwards.
        let before = if self.strict { meter.take(0.0, *rate, self.now) } else { 0 };
        if before > 0 {
            self.wait = before;
            return Err((Error::ThrottlingQuotaExceeded, Error::ThrottlingQuotaExceeded.text().into()));
        }
        let after = meter.take(count as f64, *rate, self.now);
        self.wait = if self.strict { 0 } else { after };
        Ok(())
    }

    /// Tells the client with its answer how long it has to wait.
    pub fn tell(&self, answer: Answer) -> Answer {
        if self.wait > 0 { Answer::Wait(self.wait, Box::new(answer)) } else { answer }
    }
}

impl Core {
    /// `since` is the first version of the request that knows the error.
    pub(super) fn changes(&self, call: &Call, since: i16) -> Changes {
        let limit = call.peer.account().and_then(|user| {
            let (key, rate) = self.limits.now.find(What::Changes, user, call.request.client())?;
            Some((self.directory.meter(What::Changes, key, rate, self.now), rate))
        });
        Changes { limit, now: self.now.steady as u64, strict: call.request.version >= since, wait: 0 }
    }

    pub(super) fn describe_limits(&mut self, call: &Call, r: &DescribeClientQuotasRequest<'_>, out: &mut Out) {
        use describe_client_quotas_response::*;
        self.spent += self.limits.now.len() as u64 / 4;
        let may = self.pass(call).cluster(Action::DescribeConfigs).map_err(|e| (e, e.text().to_string()));
        let found: Result<Vec<_>, Refusal> = may
            .and_then(|_| Filter::read(r))
            .map(|filter| self.limits.now.all().filter(|limit| filter.finds(limit.0)).collect());
        let message = match &found {
            Err((e, text)) => DescribeClientQuotasResponse {
                error_code: e.code(),
                error_message: Some(text),
                entries: None,
                ..Default::default()
            },
            Ok(all) => {
                let part =
                    |(entity_type, part)| borrowed(part).map(|entity_name| EntityData { entity_type, entity_name });
                let entries = all.chunk_by(|a, b| a.0 == b.0).map(|limits| EntryData {
                    entity: [(USER, &limits[0].0.user), (CLIENT, &limits[0].0.client)]
                        .into_iter()
                        .filter_map(part)
                        .collect(),
                    values: limits.iter().map(|(_, what, rate)| ValueData { key: what.name(), value: *rate }).collect(),
                });
                DescribeClientQuotasResponse {
                    error_message: None,
                    entries: Some(entries.collect()),
                    ..Default::default()
                }
            }
        };
        let answer = answer(call, &message);
        self.reply_after(self.limits.changed, call.from, answer, out);
    }

    pub(super) fn change_limits(&mut self, call: &Call, r: &AlterClientQuotasRequest<'_>, out: &mut Out) {
        use alter_client_quotas_response::*;
        let (count, more) =
            (self.limits.now.len(), r.entries.iter().flat_map(|e| &e.ops).filter(|op| !op.remove).count());
        let may = self.pass(call).cluster(Action::AlterConfigs).map_err(|e| (e, e.text().to_string()));
        let may = may.and_then(|_| match count + more {
            0..=MOST => Ok(()),
            _ => Err((
                Error::PolicyViolation,
                format!("This server holds {MOST} limits at most, and it has {count} already."),
            )),
        });
        let wanted: Vec<_> = r.entries.iter().map(|e| may.clone().and_then(|_| wanted(e))).collect();
        let twice = twice(wanted.iter().flatten().map(|l| (&l.user, &l.client)));
        let results: Vec<Result<&change::Limit<'_>, Refusal>> = wanted
            .iter()
            .map(|w| match w {
                Ok(l) if twice.contains(&(&l.user, &l.client)) => bad("The request names this entity twice."),
                Ok(l) => Ok(l),
                Err(e) => Err(e.clone()),
            })
            .collect();
        let list: Vec<_> = results.iter().flatten().filter(|l| !l.rates.is_empty()).map(|l| (*l).clone()).collect();
        if !r.validate_only && !list.is_empty() {
            self.change(&Change::Limits { list });
        }
        let entries = r.entries.iter().zip(&results).map(|(e, result)| EntryData {
            error_code: result.as_ref().err().map_or(0, |e| e.0.code()),
            error_message: result.as_ref().err().map(|e| &*e.1),
            entity: e
                .entity
                .iter()
                .map(|p| EntityData { entity_type: p.entity_type, entity_name: p.entity_name })
                .collect(),
        });
        let answer = answer(call, &AlterClientQuotasResponse { entries: entries.collect(), ..Default::default() });
        self.reply_after(self.limits.changed, call.from, answer, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::wire::Reader;

    /// Also those that do not fit into the first change of a snapshot, and whatever kind of entity they are for.
    #[test]
    fn a_start_finds_all_limits_of_a_long_list() {
        let parts = |n: usize| match n % 3 {
            0 => vec![],
            1 => vec![None],
            _ => vec![Some(n)],
        };
        let names: Vec<String> = (0..3000).map(|n| format!("{n:0100}")).collect();
        let part = |n| parts(n).into_iter().map(|n| n.map(|n| &names[n][..])).collect::<Vec<_>>();
        let limit = |n: usize| {
            let rates = [(1, 1000.0), (2, 2000.5), (3, 0.5), (4, 7.0)];
            let rates = rates.iter().filter(|r| n >> r.0 & 1 == 0).map(|r| (r.0, f64::to_bits(r.1))).collect();
            change::Limit { user: part(n), client: part(n / 3), rates }
        };
        let (mut book, mut w) = (Book::default(), Writer::default());
        book.apply(&(1..3000).map(limit).collect::<Vec<_>>(), 1);
        assert!(book.now.len() > 2000);
        book.write(&mut w);
        assert!(w.buf.len() > 2 * PART, "{} bytes", w.buf.len());
        let (mut again, mut r) = (Book::default(), Reader::new(&w.buf));
        while r.left() > 0 {
            let Change::Limits { list } = Change::read(&mut r).unwrap() else { panic!("not the limits") };
            again.apply(&list, 2);
        }
        assert!(again.now.all().eq(book.now.all()), "{} of {} limits", again.now.len(), book.now.len());
    }
}
