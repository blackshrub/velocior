//! Whether a client may do what it asks for: here the rules of `access` meet the client and the errors it hears.
use super::{
    Peer,
    access::{Action, Kind, Question, Rules, Who},
    directory::Topic,
};
use crate::protocol::{error::Error, operation};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

/// The server itself has this name in a rule. It is the only one of its kind, and Kafka's tools write it too.
pub const CLUSTER: &str = "kafka-cluster";

/// Who has not signed in.
const NOBODY: &str = "User:ANONYMOUS";

/// The roles of the users, both as they stand in a rule: `User:anna` has `Role:readers`. They change while the server runs.
pub type Roles = RwLock<HashMap<Box<str>, Vec<Box<str>>>>;

/// Who is at the other end of a connection.
#[derive(Debug, Default)]
pub struct User {
    /// As it stands in a rule, such as `User:anna`.
    pub name: Box<str>,
    /// It may do everything, whatever the rules say. So nobody can shut out everybody.
    pub admin: bool,
    pub roles: Arc<Roles>,
}

/// What one client may do. That is everything, if the server has no rules.
#[derive(Clone, Copy)]
pub struct Pass<'a> {
    peer: &'a Peer,
    rules: Option<&'a Rules>,
    /// It may do everything with a thing that no rule is about.
    open: bool,
}

impl<'a> Pass<'a> {
    pub fn new(peer: &'a Peer, rules: Option<&'a Rules>, open: bool) -> Pass<'a> {
        Pass { peer, rules: rules.filter(|_| !peer.user.get().is_some_and(|u| u.admin)), open }
    }

    pub fn is_migration(&self) -> bool {
        self.peer.user.get().is_some_and(|u| u.admin && u.name.is_empty())
    }

    /// Asks the rules about this client, if there are any.
    fn ask(&self, question: impl Fn(&Rules, &Who) -> bool) -> bool {
        let Some(rules) = self.rules else { return true };
        let host = self.peer.address.strip_prefix('/').unwrap_or(&self.peer.address);
        let Some(u) = self.peer.user.get() else { return question(rules, &Who { user: NOBODY, roles: &[], host }) };
        let roles = u.roles.read().unwrap();
        question(rules, &Who { user: &u.name, roles: roles.get(&u.name).map_or(&[], Vec::as_slice), host })
    }

    pub fn may(&self, action: Action, kind: Kind, name: &str) -> bool {
        self.ask(|rules, who| rules.verdict(&Question { who, action, kind, name }).unwrap_or(self.open))
    }

    pub fn topic(&self, action: Action, name: &str) -> Result<(), Error> {
        self.may(action, Kind::Topic, name).then_some(()).ok_or(Error::TopicNotAllowed)
    }

    pub fn group(&self, action: Action, id: &str) -> Result<(), Error> {
        self.may(action, Kind::Group, id).then_some(()).ok_or(Error::GroupNotAllowed)
    }

    pub fn cluster(&self, action: Action) -> Result<(), Error> {
        self.may(action, Kind::Cluster, CLUSTER).then_some(()).ok_or(Error::ClusterNotAllowed)
    }

    /// Whoever may create topics on the server may create each of them.
    pub fn create(&self, topic: &str) -> Result<(), Error> {
        self.cluster(Action::Create).or_else(|_| self.topic(Action::Create, topic))
    }

    /// Whether there is at least one topic to which it may do this.
    pub fn some_topic(&self, action: Action) -> bool {
        self.ask(|rules, who| {
            // No topic has an empty name, so only a rule about all of them is about this one.
            let every = Question { who, action, kind: Kind::Topic, name: "" };
            self.open && rules.verdict(&every).is_none() || rules.allows_some(who, action, Kind::Topic)
        })
    }

    /// The topic that was found under this name or an id, if the client may do this to it. About a name that is none of its business it does not
    /// learn whether there is such a topic.
    pub fn check<T: AsRef<Topic>>(&self, action: Action, name: &str, found: Result<T, Error>) -> Result<T, Error> {
        if self.rules.is_none() {
            return found;
        }
        let real = match &found {
            Ok(topic) => &*topic.as_ref().name,
            Err(Error::UnknownTopicId) => return found,
            Err(_) => name,
        };
        self.topic(action, real).and(found)
    }

    /// The topic to delete. Whoever may delete on the server may delete each of them, and whoever may see a topic learns that it does not exist.
    pub fn delete<T: AsRef<Topic>>(&self, name: &str, found: Result<T, Error>) -> Result<T, Error> {
        if self.cluster(Action::Delete).is_ok() {
            return found;
        }
        self.check(Action::Describe, name, found).and_then(|t| self.check(Action::Delete, name, Ok(t)))
    }

    /// Everything it may do with this thing, as Kafka tells it: one bit for each action. Whoever did not ask gets a number that says so.
    pub fn actions(&self, asked: bool, kind: Kind, name: &str) -> i32 {
        let possible = match kind {
            _ if !asked => return i32::MIN,
            Kind::Topic => operation::TOPIC,
            Kind::Group => operation::GROUP,
            // As in Kafka, whoever may not look at the server learns nothing about it.
            _ if !self.may(Action::Describe, kind, name) => 0,
            _ => operation::CLUSTER,
        };
        let bits = Action::LIST.iter().filter(|a| possible >> **a as i32 & 1 == 1 && self.may(**a, kind, name));
        bits.map(|a| 1 << *a as i32).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::access::Rule;

    #[test]
    fn a_client_is_known_by_its_user_and_its_address() {
        let peer = |name: Option<&str>, admin| {
            let peer = Peer::new("/10.0.0.7".into(), Default::default());
            let user = |name: &str| User { name: name.into(), admin, ..Default::default() };
            name.into_iter().for_each(|name| peer.user.set(user(name)).unwrap());
            peer
        };
        let mut rules = Rules::default();
        for (user, host, action) in [("User:anna", "10.0.0.7", Action::Read), ("User:ANONYMOUS", "*", Action::Write)] {
            let (name, user, host) = ("orders".into(), user.into(), host.into());
            assert!(rules.add(Rule { kind: Kind::Topic, name, prefix: false, user, host, action, allow: true }));
        }
        let (anna, ben, nobody) = (peer(Some("User:anna"), false), peer(Some("User:ben"), false), peer(None, false));
        let may = |peer: &Peer| Pass::new(peer, Some(&rules), false).actions(true, Kind::Topic, "orders");
        assert_eq!([may(&anna), may(&ben), may(&nobody)], [1 << 3 | 1 << 8, 0, 1 << 4 | 1 << 8]);
        // The rules do not count for an administrator, and nobody needs one where there are none.
        assert_eq!(may(&peer(Some("User:ben"), true)), operation::TOPIC);
        assert_eq!(Pass::new(&ben, None, false).actions(true, Kind::Cluster, CLUSTER), operation::CLUSTER);
        assert_eq!(Pass::new(&anna, Some(&rules), false).actions(false, Kind::Topic, "orders"), i32::MIN);

        // If that is wanted, what no rule is about is open to everybody. One rule for somebody else closes it.
        let open = Pass::new(&ben, Some(&rules), true);
        assert_eq!(open.actions(true, Kind::Topic, "orders"), 0);
        assert_eq!(open.actions(true, Kind::Topic, "wages"), operation::TOPIC);
        assert!(open.some_topic(Action::Write) && open.group(Action::Read, "app").is_ok());
        let mut closed = rules.clone();
        assert!(closed.add(Rule { name: "*".into(), ..rules.find(&Default::default())[0].clone() }));
        let closed = Pass::new(&ben, Some(&closed), true);
        assert!(!closed.some_topic(Action::Write) && closed.group(Action::Read, "app").is_ok());

        // A role counts for those who are connected already, and so does its end.
        let writers =
            Rule { user: "Role:writers".into(), action: Action::Write, ..rules.find(&Default::default())[0].clone() };
        assert!(rules.add(writers));
        let may = || Pass::new(&ben, Some(&rules), false).topic(Action::Write, "orders");
        let roles = &ben.user.get().unwrap().roles;
        assert_eq!(may(), Err(Error::TopicNotAllowed));
        roles.write().unwrap().insert("User:ben".into(), vec!["Role:others".into(), "Role:writers".into()]);
        assert_eq!(may(), Ok(()));
        roles.write().unwrap().clear();
        assert_eq!(may(), Err(Error::TopicNotAllowed));

        let pass = Pass::new(&anna, Some(&rules), false);
        let none: Result<&Topic, Error> = Err(Error::UnknownTopicOrPartition);
        assert_eq!(pass.check(Action::Read, "orders", none).unwrap_err(), Error::UnknownTopicOrPartition);
        assert_eq!(pass.check(Action::Read, "wages", none).unwrap_err(), Error::TopicNotAllowed);
        assert_eq!(pass.check(Action::Write, "orders", none).unwrap_err(), Error::TopicNotAllowed);
        let none: Result<&Topic, Error> = Err(Error::UnknownTopicId);
        assert_eq!(pass.check(Action::Read, "", none).unwrap_err(), Error::UnknownTopicId);
        assert!(pass.some_topic(Action::Read) && !pass.some_topic(Action::Write));
        assert_eq!(pass.cluster(Action::Create), Err(Error::ClusterNotAllowed));
        assert_eq!(pass.group(Action::Read, "app"), Err(Error::GroupNotAllowed));
    }
}
