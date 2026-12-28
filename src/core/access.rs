//! Who may do what. The rules mean the same as the access control lists of Apache Kafka, so that a cluster that moves
//! here can bring its own. This is only the logic: `rules` has the requests, and `pass` the questions about a client.

use std::{collections::HashMap, sync::Arc};

/// The kind of thing a rule is about. The numbers here and below are those of the Kafka protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i8)]
pub enum Kind {
    Topic = 2,
    Group = 3,
    Cluster = 4,
    /// A transactional id.
    Transaction = 5,
    /// A delegation token.
    Token = 6,
    User = 7,
}

impl Kind {
    const LIST: [Self; 6] = [Self::Topic, Self::Group, Self::Cluster, Self::Transaction, Self::Token, Self::User];

    /// `None` also for 1: it means "any" and has a place only in a filter.
    pub fn from(code: i8) -> Option<Self> {
        Self::LIST.into_iter().find(|kind| *kind as i8 == code)
    }
}

/// What somebody wants to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i8)]
pub enum Action {
    All = 2,
    Read = 3,
    Write = 4,
    Create = 5,
    Delete = 6,
    Alter = 7,
    Describe = 8,
    ClusterAction = 9,
    DescribeConfigs = 10,
    AlterConfigs = 11,
    IdempotentWrite = 12,
    CreateTokens = 13,
    DescribeTokens = 14,
    TwoPhaseCommit = 15,
}

impl Action {
    pub(super) const LIST: [Self; 14] = [
        Self::All,
        Self::Read,
        Self::Write,
        Self::Create,
        Self::Delete,
        Self::Alter,
        Self::Describe,
        Self::ClusterAction,
        Self::DescribeConfigs,
        Self::AlterConfigs,
        Self::IdempotentWrite,
        Self::CreateTokens,
        Self::DescribeTokens,
        Self::TwoPhaseCommit,
    ];

    /// `None` also for 1: it means "any" and has a place only in a filter.
    pub fn from(code: i8) -> Option<Self> {
        Self::LIST.into_iter().find(|action| *action as i8 == code)
    }

    /// Is a rule for `self` about this action?
    fn includes(self, asked: Self) -> bool {
        self == asked || self == Self::All
    }

    /// Does an allow rule for `self` bring this action along? Who may read or change a thing has to see it first, and
    /// nobody should need a second rule for that.
    fn brings(self, asked: Self) -> bool {
        match asked {
            Self::Describe => matches!(self, Self::Read | Self::Write | Self::Delete | Self::Alter),
            Self::DescribeConfigs => self == Self::AlterConfigs,
            _ => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Rule {
    pub kind: Kind,
    /// `*` stands for every name, but only when `prefix` is false.
    pub name: Box<str>,
    /// The rule is for all names that begin with `name`.
    pub prefix: bool,
    /// A whole principal like `User:anna`, or `Role:readers` for all who have this role. `User:*` stands for everybody.
    pub user: Box<str>,
    /// An address. `*` stands for every host.
    pub host: Box<str>,
    pub action: Action,
    /// False denies, and that wins over every rule that allows.
    pub allow: bool,
}

impl Rule {
    fn is_for(&self, who: &Who) -> bool {
        let user = &*self.user == who.user || &*self.user == "User:*" || who.roles.contains(&self.user);
        user && (&*self.host == who.host || &*self.host == "*")
    }

    fn covers(&self, name: &str) -> bool {
        if self.prefix { name.starts_with(&*self.name) } else { &*self.name == name || &*self.name == "*" }
    }
}

/// How a filter compares names.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(i8)]
pub enum Pattern {
    /// Literal and prefix rules with exactly this name.
    #[default]
    Any = 1,
    /// All rules that have a say about a thing of this name.
    Match = 2,
    Literal = 3,
    Prefixed = 4,
}

impl Pattern {
    const LIST: [Self; 4] = [Self::Any, Self::Match, Self::Literal, Self::Prefixed];

    pub fn from(code: i8) -> Option<Self> {
        Self::LIST.into_iter().find(|pattern| *pattern as i8 == code)
    }
}

/// Which rules to show or to remove. `None` means any, so the default finds them all.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filter {
    pub kind: Option<Kind>,
    pub name: Option<Box<str>>,
    pub pattern: Pattern,
    pub user: Option<Box<str>>,
    pub host: Option<Box<str>>,
    pub action: Option<Action>,
    pub allow: Option<bool>,
}

impl Filter {
    fn finds(&self, rule: &Rule) -> bool {
        let form = match self.pattern {
            Pattern::Any | Pattern::Match => true,
            Pattern::Literal => !rule.prefix,
            Pattern::Prefixed => rule.prefix,
        };
        let name = self.name.as_deref().is_none_or(|name| match self.pattern {
            Pattern::Match => rule.covers(name),
            _ => &*rule.name == name,
        });
        form && name
            && self.kind.is_none_or(|kind| kind == rule.kind)
            && self.user.as_ref().is_none_or(|user| *user == rule.user)
            && self.host.as_ref().is_none_or(|host| *host == rule.host)
            && self.action.is_none_or(|action| action == rule.action)
            && self.allow.is_none_or(|allow| allow == rule.allow)
    }
}

/// Who wants to do something, and from where.
#[derive(Clone, Copy, Debug)]
pub struct Who<'a> {
    pub user: &'a str,
    pub roles: &'a [Box<str>],
    pub host: &'a str,
}

/// May this client do this to the thing with this name?
#[derive(Clone, Copy, Debug)]
pub struct Question<'a> {
    pub who: &'a Who<'a>,
    pub action: Action,
    pub kind: Kind,
    pub name: &'a str,
}

/// The rules for one kind of thing. Every list is sorted, so that a rule is quickly found again.
#[derive(Clone, Default)]
struct Shelf {
    literal: HashMap<Box<str>, Vec<Rule>>,
    prefix: HashMap<Box<str>, Vec<Rule>>,
    /// Each length in bytes that a name in `prefix` has, shortest first, and the number of rules that have it. A
    /// question tries the name cut at these lengths, so its cost does not grow with the number of rules.
    lengths: Vec<(usize, usize)>,
}

impl Shelf {
    fn all(&self) -> impl Iterator<Item = &Rule> {
        self.literal.values().chain(self.prefix.values()).flatten()
    }

    fn named(&self, name: &str) -> &[Rule] {
        self.literal.get(name).map_or(&[], Vec::as_slice)
    }

    /// The prefix rules for the beginnings of this name.
    fn beginnings<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Rule> {
        let lengths = self.lengths.iter().map(|(length, _)| *length).take_while(|length| *length <= name.len());
        // A cut through the middle of a letter is no beginning, and it would panic.
        let lengths = lengths.filter(|length| name.is_char_boundary(*length));
        lengths.filter_map(|length| self.prefix.get(&name[..length])).flatten()
    }
}

/// A copy shares what has not changed since, so that everybody who asks can have one.
#[derive(Clone, Default)]
pub struct Rules {
    /// The place is the number of the kind, so the first two stay empty.
    kinds: [Arc<Shelf>; 8],
    len: usize,
    version: u64,
}

impl Rules {
    /// False when the rule was there already.
    pub fn add(&mut self, rule: Rule) -> bool {
        let Shelf { literal, prefix, lengths } = Arc::make_mut(&mut self.kinds[rule.kind as usize]);
        let list = if rule.prefix { prefix } else { literal }.entry(rule.name.clone()).or_default();
        let Err(place) = list.binary_search(&rule) else { return false };
        if rule.prefix {
            match lengths.binary_search_by_key(&rule.name.len(), |(length, _)| *length) {
                Ok(at) => lengths[at].1 += 1,
                Err(at) => lengths.insert(at, (rule.name.len(), 1)),
            }
        }
        list.insert(place, rule);
        self.len += 1;
        self.version += 1;
        true
    }

    /// False when there was no such rule.
    pub fn remove(&mut self, rule: &Rule) -> bool {
        let Shelf { literal, prefix, lengths } = Arc::make_mut(&mut self.kinds[rule.kind as usize]);
        let lists = if rule.prefix { prefix } else { literal };
        let Some(list) = lists.get_mut(&rule.name) else { return false };
        let Ok(place) = list.binary_search(rule) else { return false };
        list.remove(place);
        if list.is_empty() {
            lists.remove(&rule.name);
        }
        if rule.prefix {
            let at = lengths.partition_point(|(length, _)| *length < rule.name.len());
            lengths[at].1 -= 1;
            if lengths[at].1 == 0 {
                lengths.remove(at);
            }
        }
        self.len -= 1;
        self.version += 1;
        true
    }

    /// Returns the rules sorted.
    pub fn find(&self, filter: &Filter) -> Vec<Rule> {
        let rules = self.kinds.iter().flat_map(|shelf| shelf.all());
        let mut found: Vec<Rule> = rules.filter(|rule| filter.finds(rule)).cloned().collect();
        found.sort_unstable();
        found
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Goes up with every change. As long as it stays the same, a connection can keep the answers it has.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// `None` if no rule is about this thing, not for anybody.
    pub fn verdict(&self, question: &Question) -> Option<bool> {
        let Question { who, action, kind, name } = *question;
        let shelf = &self.kinds[kind as usize];
        let mut verdict = None;
        for rule in shelf.named(name).iter().chain(shelf.named("*")).chain(shelf.beginnings(name)) {
            let allowed = verdict.get_or_insert(false);
            if !rule.is_for(who) {
                continue;
            }
            if rule.allow {
                *allowed |= rule.action.includes(action) || rule.action.brings(action);
            } else if rule.action.includes(action) {
                return Some(false);
            }
        }
        verdict
    }

    /// Is there at least one thing of this kind to which this client may do this? As in Kafka, no action brings another
    /// one along here: a rule for Read is enough to describe that topic, but it does not count when Describe is asked.
    pub fn allows_some(&self, who: &Who, action: Action, kind: Kind) -> bool {
        let shelf = &self.kinds[kind as usize];
        let fits = |rule: &Rule| rule.action.includes(action) && rule.is_for(who);
        let allows = |rule: &Rule| rule.allow && fits(rule);
        let denies = |rule: &Rule| !rule.allow && fits(rule);
        let every = shelf.named("*");
        if every.iter().any(denies) {
            return false;
        }
        // Prefixes never deny every name, so a rule that allows `*` always has one left. The same goes for a prefix
        // that is allowed: only a deny rule for the same or a shorter prefix takes all of its names away.
        every.iter().any(allows)
            || shelf.all().filter(|rule| allows(rule)).any(|rule| {
                let denied = shelf.beginnings(&rule.name).any(denies);
                !denied && (rule.prefix || !shelf.named(&rule.name).iter().any(denies))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{Action::*, *};
    use crate::hash::Random;

    const KINDS: [Kind; 2] = [Kind::Topic, Kind::Group];
    const NAMES: [&str; 4] = ["a", "ab", "abé", "*"];
    const USERS: [&str; 5] = ["User:anna", "User:ben", "User:*", "Role:readers", "Role:writers"];
    const HOSTS: [&str; 3] = ["10.0.0.1", "10.0.0.2", "*"];
    const ACTIONS: [Action; 8] = [All, Read, Write, Delete, Alter, Describe, DescribeConfigs, AlterConfigs];

    #[test]
    fn the_numbers_are_those_of_the_protocol() {
        let known = |from: fn(i8) -> Option<i8>| (i8::MIN..=i8::MAX).filter_map(from).collect::<Vec<i8>>();
        assert_eq!(known(|code| Kind::from(code).map(|kind| kind as i8)), Vec::from_iter(2..=7));
        assert_eq!(known(|code| Action::from(code).map(|action| action as i8)), Vec::from_iter(2..=15));
        assert_eq!(known(|code| Pattern::from(code).map(|pattern| pattern as i8)), Vec::from_iter(1..=4));
    }

    fn called(name: &str) -> Action {
        Action::LIST.into_iter().find(|action| format!("{action:?}") == name).unwrap()
    }

    #[test]
    fn rules_mean_what_they_mean_in_kafka() {
        // Anna, who is a reader, asks from 10.0.0.1, always about a topic.
        let cases: &[(&[&str], &str, bool)] = &[
            (&[], "Read orders", false),
            (&["allow User:anna 10.0.0.1 Read literal orders"], "Read orders", true),
            (&["allow User:anna 10.0.0.2 Read literal orders"], "Read orders", false),
            (&["allow User:ben * Read literal orders"], "Read orders", false),
            (&["allow User:* * All literal *"], "Read orders", true),
            (&["allow User:anna * Read literal ord"], "Read orders", false),
            (&["allow User:anna * Read prefix ord"], "Read orders", true),
            (&["allow User:anna * Read prefix orders-eu"], "Read orders", false),
            (&["allow User:anna * Read prefix *"], "Read orders", false),
            (&["allow User:anna * Read literal orders"], "Describe orders", true),
            (&["allow User:anna * Describe literal orders"], "Read orders", false),
            (&["allow User:anna * Create literal orders"], "Describe orders", false),
            (&["allow User:anna * AlterConfigs literal orders"], "DescribeConfigs orders", true),
            (&["allow User:anna * Read literal orders", "deny User:* * All literal *"], "Read orders", false),
            (&["allow User:anna * All literal orders", "deny User:anna * Read prefix ord"], "Read orders", false),
            (
                &["allow User:anna * All literal orders", "deny User:anna * Read literal orders"],
                "Describe orders",
                true,
            ),
            (&["allow User:anna * Read literal orders", "deny User:ben * Read literal orders"], "Read orders", true),
            (&["allow Role:readers * Read literal orders"], "Read orders", true),
            (&["allow Role:writers * Read literal orders"], "Read orders", false),
            (&["allow User:readers * Read literal orders"], "Read orders", false),
            (
                &["allow User:anna * Read literal orders", "deny Role:readers * Read literal orders"],
                "Read orders",
                false,
            ),
        ];
        for (lines, asked, answer) in cases {
            let mut rules = Rules::default();
            for line in *lines {
                let words: Vec<&str> = line.split(' ').collect();
                rules.add(Rule {
                    kind: Kind::Topic,
                    name: words[5].into(),
                    prefix: words[4] == "prefix",
                    user: words[1].into(),
                    host: words[2].into(),
                    action: called(words[3]),
                    allow: words[0] == "allow",
                });
            }
            let (action, name) = asked.split_once(' ').unwrap();
            let action = called(action);
            let who = Who { user: "User:anna", roles: &["Role:readers".into()], host: "10.0.0.1" };
            let question = Question { who: &who, action, kind: Kind::Topic, name };
            assert_eq!(rules.verdict(&question).unwrap_or(false), *answer, "{asked} with {lines:?}");
        }
    }

    fn pick<T: Copy>(random: &mut Random, from: &[T]) -> T {
        from[random.below(from.len() as u64) as usize]
    }

    /// Every second name is one of the rules. Otherwise hardly any question would meet a literal rule.
    fn draw_name<'a>(random: &mut Random, names: &'a [String]) -> &'a str {
        if random.below(2) == 0 { pick(random, &NAMES) } else { &names[random.below(names.len() as u64) as usize] }
    }

    fn draw_rule(random: &mut Random) -> Rule {
        Rule {
            kind: pick(random, &KINDS),
            name: pick(random, &NAMES).into(),
            prefix: random.below(2) == 0,
            user: pick(random, &USERS).into(),
            host: pick(random, &HOSTS).into(),
            action: pick(random, &ACTIONS),
            allow: random.below(3) > 0,
        }
    }

    fn draw_filter(random: &mut Random, names: &[String]) -> Filter {
        let pattern = pick(random, &Pattern::LIST);
        let name: Box<str> = draw_name(random, names).into();
        let rule = draw_rule(random);
        let mut some = || random.below(3) == 0;
        Filter {
            kind: some().then_some(rule.kind),
            name: some().then_some(name),
            pattern,
            user: some().then_some(rule.user),
            host: some().then_some(rule.host),
            action: some().then_some(rule.action),
            allow: some().then_some(rule.allow),
        }
    }

    // From here on the plain version: it reads the text of the rules word by word and knows no index.

    fn covers(rule: &Rule, name: &str) -> bool {
        *rule.name == *name || (rule.prefix && name.starts_with(&*rule.name)) || (!rule.prefix && *rule.name == *"*")
    }

    fn finds(filter: &Filter, rule: &Rule) -> bool {
        let name = filter.name.as_ref();
        let named = match filter.pattern {
            Pattern::Any => name.is_none_or(|name| *name == rule.name),
            Pattern::Match => name.is_none_or(|name| covers(rule, name)),
            Pattern::Literal => !rule.prefix && name.is_none_or(|name| *name == rule.name),
            Pattern::Prefixed => rule.prefix && name.is_none_or(|name| *name == rule.name),
        };
        named
            && [None, Some(rule.kind)].contains(&filter.kind)
            && [None, Some(rule.user.clone())].contains(&filter.user)
            && [None, Some(rule.host.clone())].contains(&filter.host)
            && [None, Some(rule.action)].contains(&filter.action)
            && [None, Some(rule.allow)].contains(&filter.allow)
    }

    fn compare(rules: &Rules, plain: &[Rule], random: &mut Random, names: &[String]) {
        for _ in 0..4 {
            let (user, host) = (pick(random, &USERS[..2]), pick(random, &HOSTS[..2]));
            let roles: Vec<Box<str>> =
                USERS[3..].iter().filter(|_| random.below(2) == 0).map(|r| (*r).into()).collect();
            let who = Who { user, roles: &roles, host };
            let (action, kind) = (pick(random, &ACTIONS), pick(random, &KINDS));
            let question = Question { who: &who, action, kind, name: draw_name(random, names) };
            let mut about: Vec<&Rule> = plain.iter().filter(|rule| rule.kind == kind).collect();
            about.retain(|rule| [user, "User:*"].contains(&&*rule.user) || roles.contains(&rule.user));
            about.retain(|rule| [host, "*"].contains(&&*rule.host));
            let exact = |rule: &Rule| [action, All].contains(&rule.action);
            let implied = |rule: &Rule| match rule.action {
                Read | Write | Delete | Alter => action == Describe,
                AlterConfigs => action == DescribeConfigs,
                _ => false,
            };
            let fitting = || about.iter().filter(|rule| covers(rule, question.name));
            let allowed = fitting().any(|rule| rule.allow && (exact(rule) || implied(rule)));
            let denied = fitting().any(|rule| !rule.allow && exact(rule));
            let any = plain.iter().any(|rule| rule.kind == kind && covers(rule, question.name));
            assert_eq!(rules.verdict(&question), any.then_some(allowed && !denied), "{question:?} with {plain:?}");

            about.retain(|rule| exact(rule));
            let some = !about.is_empty()
                && names.iter().any(|name| {
                    let fits = |allow| about.iter().any(|rule| rule.allow == allow && covers(rule, name));
                    fits(true) && !fits(false)
                });
            assert_eq!(rules.allows_some(&who, action, kind), some, "{question:?} with {plain:?}");
        }
    }

    #[test]
    fn random_stories_end_like_a_plain_walk() {
        // Every name of up to four letters, short ones more than once, and a fresh one that no rule begins.
        let letters = ["", "a", "b", "é", "*"];
        let name = |n: usize| [n / 125, n / 25 % 5, n / 5 % 5, n % 5].map(|at| letters[at]).concat();
        let names: Vec<String> = (0..625).map(name).chain(["fresh".into()]).collect();
        let mut random = Random(28);
        for _ in 0..20_000 {
            let (mut rules, mut plain) = (Rules::default(), Vec::new());
            for _ in 0..random.below(7) {
                let rule = draw_rule(&mut random);
                let (new, before) = (!plain.contains(&rule), rules.version());
                assert_eq!(rules.add(rule.clone()), new);
                assert_eq!(rules.version() > before, new);
                if new {
                    plain.push(rule);
                }
            }
            compare(&rules, &plain, &mut random, &names);

            let filter = draw_filter(&mut random, &names);
            let (mut hit, rest): (Vec<Rule>, Vec<Rule>) = plain.into_iter().partition(|rule| finds(&filter, rule));
            hit.sort();
            let before = rules.version();
            assert_eq!(rules.find(&filter), hit, "{filter:?}");
            assert!(
                hit.iter().all(|rule| rules.remove(rule)) && !hit.iter().any(|rule| rules.remove(rule)),
                "{filter:?}"
            );
            assert_eq!((rules.len(), rules.version() > before), (rest.len(), !hit.is_empty()));
            compare(&rules, &rest, &mut random, &names);

            // Nothing stays behind, above all no length that every later question would have to try.
            assert!(rules.find(&Filter::default()).iter().all(|rule| rules.remove(rule)));
            let bare = |shelf: &Arc<Shelf>| {
                shelf.all().count() + shelf.lengths.len() + shelf.literal.len() + shelf.prefix.len()
            };
            assert!(rules.is_empty() && rules.kinds.iter().map(bare).sum::<usize>() == 0);
        }
    }
}
