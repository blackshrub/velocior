//! The regular expressions that consumers of a group subscribe with. The topics of each one are kept, so that a name is only matched
//! when the topic is made or the pattern is new, and not whenever a member asks.
use regex_lite::{Regex, RegexBuilder};
use std::collections::{BTreeMap, BTreeSet};

/// Regular expressions for names of topics, and the topics each of them stands for.
#[derive(Default)]
pub struct Patterns {
    all: BTreeMap<Box<str>, Pattern>,
}

struct Pattern {
    regex: Regex,
    users: usize,
    names: BTreeSet<Box<str>>,
}

impl Patterns {
    /// One more member uses this pattern. `topics` are all names there are; they are only looked at if the pattern is new.
    /// False if it is not valid.
    pub fn add<'a>(&mut self, text: &str, topics: impl IntoIterator<Item = &'a str>) -> bool {
        if let Some(p) = self.all.get_mut(text) {
            p.users += 1;
            return true;
        }
        let Some(regex) = compile(text, 1 << 18) else { return false };
        let names = topics.into_iter().filter(|t| regex.is_match(t)).map(Into::into).collect();
        self.all.insert(text.into(), Pattern { regex, users: 1, names });
        true
    }

    /// One member less uses it. With the last one it goes.
    pub fn remove(&mut self, text: &str) {
        let Some(p) = self.all.get_mut(text) else { return };
        p.users -= 1;
        if p.users == 0 {
            self.all.remove(text);
        }
    }

    /// A topic was made. Whether a pattern stands for it.
    pub fn made(&mut self, name: &str) -> bool {
        let mut any = false;
        for p in self.all.values_mut().filter(|p| p.regex.is_match(name)) {
            p.names.insert(name.into());
            any = true;
        }
        any
    }

    /// A topic is gone. Whether a pattern stood for it.
    pub fn gone(&mut self, name: &str) -> bool {
        let mut any = false;
        for p in self.all.values_mut() {
            any |= p.names.remove(name);
        }
        any
    }

    /// The topics of a pattern, in order. None at all if nobody uses it.
    pub fn names(&self, text: &str) -> impl Iterator<Item = &str> {
        self.all.get(text).into_iter().flat_map(|p| &p.names).map(|n| &**n)
    }

    /// Fails if the patterns are not exactly those of the members, given one by one.
    pub fn audit<'a>(&self, members: impl Iterator<Item = &'a str>) {
        let mut users = BTreeMap::<&str, usize>::new();
        members.for_each(|text| *users.entry(text).or_default() += 1);
        let counted: BTreeMap<&str, usize> = self.all.iter().map(|(text, p)| (&**text, p.users)).collect();
        assert_eq!(counted, users, "the patterns and how many use them");
    }
}

/// The expression for whole names, as in Kafka, if it takes no more than `size` bytes. The text is compiled alone first: `a)|(b` is not valid, but would be between the brackets.
pub fn compile(text: &str, size: usize) -> Option<Regex> {
    if text.is_empty() || text.len() > 1000 {
        return None;
    }
    let build = |t: &str| RegexBuilder::new(t).size_limit(size).build().ok();
    build(text)?;
    build(&format!("^(?:{text})$"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOPICS: [&str; 5] = ["orders-eu", "b", "orders", "ab", "a"];

    fn names(p: &Patterns, text: &str) -> String {
        p.names(text).collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn the_whole_name_has_to_match() {
        let mut p = Patterns::default();
        for (text, all) in [("orders", "orders"), ("orders.*", "orders orders-eu"), ("rder", ""), ("a|ab", "a ab")] {
            assert!(p.add(text, TOPICS));
            assert_eq!(names(&p, text), all, "{text}");
        }
    }

    #[test]
    fn refused_texts_leave_nothing() {
        let mut p = Patterns::default();
        let long = "a".repeat(1001);
        for text in ["(", "a)|(b", "", &long, "(a{1000}){1000}"] {
            assert!(!p.add(text, TOPICS), "{text}");
        }
        assert!(p.all.is_empty());
        assert!(p.add(&long[1..], TOPICS));
    }

    #[test]
    fn a_pattern_goes_with_its_last_user() {
        let mut p = Patterns::default();
        assert!(p.add("a.*", TOPICS));
        assert!(p.add("a.*", ["abc"]));
        assert_eq!(names(&p, "a.*"), "a ab");
        p.remove("a.*");
        assert_eq!(names(&p, "a.*"), "a ab");
        p.remove("a.*");
        p.remove("a.*");
        assert_eq!(names(&p, "a.*"), "");
        assert!(!p.made("abc"));
    }

    #[test]
    fn topics_come_and_go() {
        let mut p = Patterns::default();
        assert!(p.add("orders.*", ["orders"]));
        assert!(p.add(".*-eu", []));
        for _ in 0..2 {
            assert!(p.made("orders-eu"));
            assert_eq!(names(&p, "orders.*"), "orders orders-eu");
            assert_eq!(names(&p, ".*-eu"), "orders-eu");
        }
        assert!(!p.made("bills"));
        assert!(p.gone("orders-eu"));
        assert!(!p.gone("orders-eu"));
        assert!(!p.gone("bills"));
        assert_eq!(names(&p, "orders.*"), "orders");
        assert_eq!(names(&p, ".*-eu"), "");
    }

    #[test]
    fn names_come_in_order() {
        let mut p = Patterns::default();
        assert!(p.add(".*", TOPICS));
        assert!(p.made("aa"));
        assert_eq!(names(&p, ".*"), "a aa ab b orders orders-eu");
    }
}
