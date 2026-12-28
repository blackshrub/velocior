//! The requests that show and change who may do what. What a rule means stands in `access`.
use super::{
    Call, Core, Out,
    access::{Action, Filter, Kind, Pattern, Rule, Rules},
    answer, change,
    change::Change,
    directory::Directory,
    pass::CLUSTER,
};
use crate::protocol::{error::Error, messages::*, wire::Writer};
use std::{collections::VecDeque, sync::Arc};

/// The rules as the core knows them, and as everybody does: the last changes may not be on disk yet.
#[derive(Default)]
pub struct Book {
    pub now: Arc<Rules>,
    known: Arc<Rules>,
    /// Which rules come or go with each of these changes.
    news: VecDeque<(u64, bool, Vec<Rule>)>,
    /// The last change.
    pub changed: u64,
}

impl Book {
    pub fn apply(&mut self, change: &Change<'_>, entry: u64) {
        let (Change::Rules { list } | Change::NoRules { list }) = change else { return };
        let (new, list) =
            (matches!(change, Change::Rules { .. }), list.iter().filter_map(Rule::read).collect::<Vec<_>>());
        turn(&mut self.now, new, list.iter().cloned());
        self.news.push_back((entry, new, list));
        self.changed = entry;
    }

    /// All of them, for a start of the server.
    pub fn write(&self, w: &mut Writer) {
        let all = self.now.find(&Filter::default());
        for list in parts(&all.iter().collect::<Vec<_>>(), PART) {
            Change::Rules { list }.write(w);
        }
    }

    /// Tells everybody about the changes up to this one.
    pub fn publish(&mut self, change: u64, to: &Directory) {
        let before = self.known.version();
        while let Some((_, new, list)) = self.news.pop_front_if(|n| n.0 <= change) {
            turn(&mut self.known, new, list.into_iter());
        }
        if self.known.version() != before {
            to.set_rules(self.known.clone());
        }
    }
}

/// Rules for changes that are about as long as this at most.
fn parts<'a>(rules: &[&'a Rule], most: usize) -> Vec<Vec<change::Rule<'a>>> {
    let (mut parts, mut size) = (Vec::new(), most);
    for rule in rules {
        let len = rule.name.len() + rule.user.len() + rule.host.len() + 16;
        size += len;
        if size > most {
            parts.push(Vec::new());
            size = len;
        }
        parts.last_mut().unwrap().push(rule.noted());
    }
    parts
}

fn turn(rules: &mut Arc<Rules>, new: bool, list: impl Iterator<Item = Rule>) {
    let rules = Arc::make_mut(rules);
    for rule in list {
        if new {
            rules.add(rule)
        } else {
            rules.remove(&rule)
        };
    }
}

/// An error, and what is wrong.
pub(super) type Refusal = (Error, String);

/// How the protocol writes whether a rule denies or allows.
const DENY: i8 = 2;
const ALLOW: i8 = 3;
/// About so many bytes of rules go into one change of a snapshot.
pub(super) const PART: usize = 64 << 10;

pub(super) fn bad<T>(text: impl Into<String>) -> Result<T, Refusal> {
    Err((Error::InvalidRequest, text.into()))
}

/// Reads a number that may also say "any". None of the others is unknown to Kafka, so a wrong one must not find everything.
fn any<T>(code: i8, from: fn(i8) -> Option<T>, what: &str) -> Result<Option<T>, Refusal> {
    match (code, from(code)) {
        (1, _) => Ok(None),
        (_, Some(x)) => Ok(Some(x)),
        _ => bad(format!("There is no {what} with the number {code}.")),
    }
}

fn verdict(code: i8) -> Option<bool> {
    [(DENY, false), (ALLOW, true)].into_iter().find(|v| v.0 == code).map(|v| v.1)
}

impl Rule {
    /// The rule that somebody wants to have.
    fn wanted(r: &create_acls_request::AclCreation<'_>) -> Result<Rule, Refusal> {
        let known = |x: Result<Option<_>, _>, what| x.and_then(|x| x.ok_or(()).or_else(|_| bad(what)));
        let kind = known(any(r.resource_type, Kind::from, "resource type"), "A rule is for one resource type.")?;
        let action = any(r.operation, Action::from, "operation")?;
        let Some(action) = action else { return bad("A rule is for one operation, or for all of them.") };
        let Some(allow) = verdict(r.permission_type) else { return bad("A rule allows or denies.") };
        let prefix = match Pattern::from(r.resource_pattern_type) {
            Some(Pattern::Literal) => false,
            Some(Pattern::Prefixed) => true,
            _ => return bad("The pattern of a rule is literal or prefixed."),
        };
        let name = r.resource_name;
        if name.is_empty() {
            return bad("The name of the resource is empty.");
        }
        if kind == Kind::Cluster && (name != CLUSTER || prefix) {
            return bad(format!("The only valid name for the cluster is {CLUSTER}."));
        }
        if !r.principal.split_once(':').is_some_and(|(kind, name)| ["User", "Role"].contains(&kind) && !name.is_empty())
        {
            let why =
                "is neither a user nor a role. It has to look like User:anna or Role:readers, or User:* for everybody.";
            return bad(format!("{} {why}", r.principal));
        }
        if r.host.is_empty() {
            return bad("The host is empty. It is an IP address, or * for all.");
        }
        Ok(Rule { kind, name: name.into(), prefix, user: r.principal.into(), host: r.host.into(), action, allow })
    }

    fn pattern(&self) -> i8 {
        if self.prefix { Pattern::Prefixed as i8 } else { Pattern::Literal as i8 }
    }

    fn permission(&self) -> i8 {
        if self.allow { ALLOW } else { DENY }
    }

    fn noted(&self) -> change::Rule<'_> {
        let Rule { kind, name, prefix, user, host, action, allow } = self;
        let (kind, action) = (*kind as i8, *action as i8);
        change::Rule { kind, name, prefix: *prefix, user, host, action, allow: *allow }
    }

    /// None if a newer version of the server knows more than this one.
    fn read(r: &change::Rule<'_>) -> Option<Rule> {
        let (kind, action) = (Kind::from(r.kind)?, Action::from(r.action)?);
        let (name, user, host) = (r.name.into(), r.user.into(), r.host.into());
        Some(Rule { kind, name, prefix: r.prefix, user, host, action, allow: r.allow })
    }
}

fn described(r: &Rule) -> describe_acls_response::AclDescription<'_> {
    let (operation, permission_type) = (r.action as i8, r.permission());
    describe_acls_response::AclDescription { principal: &r.user, host: &r.host, operation, permission_type }
}

fn gone(r: &Rule) -> delete_acls_response::DeleteAclsMatchingAcl<'_> {
    delete_acls_response::DeleteAclsMatchingAcl {
        error_code: 0,
        error_message: None,
        resource_type: r.kind as i8,
        resource_name: &r.name,
        pattern_type: r.pattern(),
        principal: &r.user,
        host: &r.host,
        operation: r.action as i8,
        permission_type: r.permission(),
    }
}

/// The parts of a filter, in the order in which the requests have them.
type Asked<'a> = (i8, Option<&'a str>, i8, Option<&'a str>, Option<&'a str>, i8, i8);

fn filter((kind, name, pattern, user, host, action, permission): Asked<'_>) -> Result<Filter, Refusal> {
    Ok(Filter {
        kind: any(kind, Kind::from, "resource type")?,
        name: name.map(Into::into),
        pattern: Pattern::from(pattern).ok_or(()).or_else(|_| bad(format!("There is no pattern {pattern}.")))?,
        user: user.map(Into::into),
        host: host.map(Into::into),
        action: any(action, Action::from, "operation")?,
        allow: any(permission, verdict, "permission")?,
    })
}

impl Core {
    /// Whether this client may see or change the rules.
    fn may_use_rules(&self, call: &Call, action: Action) -> Result<(), Refusal> {
        let error = match self.settings.admins.is_empty() {
            true => Err(Error::NoRules),
            false => self.pass(call).cluster(action),
        };
        error.map_err(|e| (e, e.text().into()))
    }

    pub(super) fn describe_rules(&mut self, call: &Call, r: &DescribeAclsRequest<'_>, out: &mut Out) {
        use describe_acls_response::*;
        let r = (
            r.resource_type_filter,
            r.resource_name_filter,
            r.pattern_type_filter,
            r.principal_filter,
            r.host_filter,
            r.operation,
            r.permission_type,
        );
        let found = self.may_use_rules(call, Action::Describe).and_then(|_| filter(r)).map(|f| self.rules.now.find(&f));
        self.spent += self.rules.now.len() as u64 / 4;
        let message = match &found {
            Err((e, text)) => {
                DescribeAclsResponse { error_code: e.code(), error_message: Some(text), ..Default::default() }
            }
            Ok(all) => {
                let same = |a: &Rule, b: &Rule| (a.kind, &a.name, a.prefix) == (b.kind, &b.name, b.prefix);
                let resources = all.chunk_by(same).map(|rules| DescribeAclsResource {
                    resource_type: rules[0].kind as i8,
                    resource_name: &rules[0].name,
                    pattern_type: rules[0].pattern(),
                    acls: rules.iter().map(described).collect(),
                });
                DescribeAclsResponse { error_message: None, resources: resources.collect(), ..Default::default() }
            }
        };
        let answer = answer(call, &message);
        self.reply_after(self.rules.changed, call.from, answer, out);
    }

    pub(super) fn create_rules(&mut self, call: &Call, r: &CreateAclsRequest<'_>, out: &mut Out) {
        use create_acls_response::*;
        let may = self.may_use_rules(call, Action::Alter);
        let one = |r| may.clone().and_then(|_| Rule::wanted(r));
        let wanted: Vec<Result<Rule, Refusal>> = r.creations.iter().map(one).collect();
        let new: Vec<_> = wanted.iter().flatten().map(Rule::noted).collect();
        if !new.is_empty() {
            self.change(&Change::Rules { list: new });
        }
        let results = wanted.iter().map(|w| match w {
            Ok(_) => AclCreationResult { error_code: 0, error_message: None },
            Err((e, text)) => AclCreationResult { error_code: e.code(), error_message: Some(text) },
        });
        let answer = answer(call, &CreateAclsResponse { results: results.collect(), ..Default::default() });
        self.reply_after(self.rules.changed, call.from, answer, out);
    }

    pub(super) fn delete_rules(&mut self, call: &Call, r: &DeleteAclsRequest<'_>, out: &mut Out) {
        use delete_acls_response::*;
        let may = self.may_use_rules(call, Action::Alter);
        let one = |r: &delete_acls_request::DeleteAclsFilter<'_>| {
            let r = (
                r.resource_type_filter,
                r.resource_name_filter,
                r.pattern_type_filter,
                r.principal_filter,
                r.host_filter,
                r.operation,
                r.permission_type,
            );
            may.clone().and_then(|_| filter(r)).map(|f| self.rules.now.find(&f))
        };
        let found: Vec<Result<Vec<Rule>, Refusal>> = r.filters.iter().map(one).collect();
        self.spent += (r.filters.len() * self.rules.now.len()) as u64 / 4;
        let mut all: Vec<&Rule> = found.iter().flatten().flatten().collect();
        all.sort_unstable();
        all.dedup();
        // A short filter can find more than one change has room for.
        for list in parts(&all, self.settings.batch() / 2) {
            self.change(&Change::NoRules { list });
        }
        let filter_results = found.iter().map(|f| match f {
            Ok(rules) => {
                let matching_acls = rules.iter().map(gone).collect();
                DeleteAclsFilterResult { error_code: 0, error_message: None, matching_acls }
            }
            Err((e, text)) => {
                DeleteAclsFilterResult { error_code: e.code(), error_message: Some(text), ..Default::default() }
            }
        });
        let message = DeleteAclsResponse { filter_results: filter_results.collect(), ..Default::default() };
        let answer = answer(call, &message);
        self.reply_after(self.rules.changed, call.from, answer, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::wire::Reader;

    /// A rule for a topic with a name of this length.
    fn rule(n: usize, len: usize) -> Rule {
        let (name, user, host) = (format!("{n:0len$}").into(), "User:anna".into(), "*".into());
        Rule { kind: Kind::Topic, name, prefix: n & 1 == 0, user, host, action: Action::Read, allow: n & 6 > 0 }
    }

    #[test]
    fn a_long_list_becomes_several_changes() {
        let all: Vec<Rule> = (0..2000).map(|n| rule(n, if n == 700 { 30_000 } else { 100 })).collect();
        let lists = parts(&all.iter().collect::<Vec<_>>(), 20_000);
        assert!(lists.len() > 10);
        let mut found = Vec::new();
        for list in lists {
            let (one, mut w) = (list.len() == 1, Writer::default());
            Change::Rules { list }.write(&mut w);
            assert!(w.buf.len() <= 20_000 || one, "{} bytes", w.buf.len());
            let Change::Rules { list } = Change::read(&mut Reader::new(&w.buf)).unwrap() else {
                panic!("not the rules")
            };
            found.extend(list.iter().filter_map(Rule::read));
        }
        assert_eq!(found, all);
        assert!(parts(&[], 20_000).is_empty());
    }

    /// Also those that do not fit into the first change of a snapshot.
    #[test]
    fn a_start_finds_all_rules_of_a_long_list() {
        let all: Vec<Rule> = (0..2000).map(|n| rule(n, 100)).collect();
        let (mut book, mut w) = (Book::default(), Writer::default());
        book.apply(&Change::Rules { list: all.iter().map(Rule::noted).collect() }, 1);
        book.write(&mut w);
        assert!(w.buf.len() > 2 * PART, "{} bytes", w.buf.len());
        let (mut again, mut r) = (Book::default(), Reader::new(&w.buf));
        while r.left() > 0 {
            again.apply(&Change::read(&mut r).unwrap(), 2);
        }
        let found = again.now.find(&Filter::default());
        assert!(found.len() == all.len() && found == book.now.find(&Filter::default()), "{} rules", found.len());
    }

    #[test]
    fn who_asks_for_nonsense_hears_what_is_wrong() {
        let good = create_acls_request::AclCreation {
            resource_type: 2,
            resource_name: "orders",
            resource_pattern_type: 3,
            principal: "User:anna",
            host: "*",
            operation: 3,
            permission_type: 3,
        };
        assert_eq!(
            Rule::wanted(&good).unwrap(),
            Rule { name: "orders".into(), prefix: false, allow: true, ..rule(2, 1) }
        );
        let mut bad = [(); 10].map(|_| good.clone());
        bad[0].resource_type = 1;
        bad[1].resource_type = 9;
        bad[2].resource_name = "";
        bad[3].resource_pattern_type = 2;
        bad[4].principal = "anna";
        bad[5].principal = "User:";
        bad[6].host = "";
        bad[7].operation = 1;
        bad[8].permission_type = 1;
        // The server has only one name.
        bad[9].resource_type = 4;
        for r in bad {
            assert_eq!(Rule::wanted(&r).unwrap_err().0, Error::InvalidRequest, "{r:?}");
        }
        // What nobody knows must not mean everything.
        for wrong in [
            (99, 3, 1, 1),
            (2, 9, 1, 1),
            (2, 3, 99, 1),
            (2, 3, 1, 9),
            (0, 3, 1, 1),
            (2, 0, 1, 1),
            (2, 3, 0, 1),
            (2, 3, 1, 0),
        ] {
            let (kind, pattern, action, permission) = wrong;
            assert!(filter((kind, None, pattern, None, None, action, permission)).is_err(), "{wrong:?}");
        }
        assert_eq!(
            filter((1, None, 1, None, None, 1, 1)).unwrap(),
            Filter { pattern: Pattern::Any, ..Default::default() }
        );
    }
}
