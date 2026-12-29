//! The core returns group names in order, a piece at a time. Filtering and encoding belong to the front.
use super::{Front, HEAVY, Permit, State};
use crate::{
    core::{
        Address, Answer, Ask, Event, Listed, Peer,
        access::{Action, Kind},
        pass::CLUSTER,
    },
    protocol::{
        messages::{ListGroupsResponse, list_groups_response::ListedGroup},
        request::{Body, Request, respond},
    },
};
use std::sync::Arc;

pub struct Groups {
    request: Request,
    permit: Permit,
    states: Vec<&'static str>,
    types: Vec<&'static str>,
    found: Vec<Listed>,
}

impl Front {
    pub(super) fn list_groups(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let Body::ListGroups(r) = request.body() else { unreachable!() };
        // Even a long filter costs only one pass per possible value, never one per group.
        let keep = |all: &[&'static str], wanted: &[&str]| {
            all.iter()
                .copied()
                .filter(|s| wanted.is_empty() || wanted.iter().any(|w| w.eq_ignore_ascii_case(s)))
                .collect()
        };
        let states =
            keep(&["Empty", "Stable", "PreparingRebalance", "CompletingRebalance", "Reconciling"], &r.states_filter);
        let types = keep(&["Classic", "Consumer"], &r.types_filter);
        let permit = self.permit(peer);
        self.events.push(Event::Ask(from, Ask::ListGroups(None)));
        State::Groups(Box::new(Groups { request, permit, states, types, found: Vec::new() }))
    }

    pub(super) fn listed(
        &mut self,
        to: Address,
        mut groups: Box<Groups>,
        list: Vec<Listed>,
        more: Option<(Arc<str>, Arc<str>)>,
    ) -> State {
        if groups.permit.peer.is_gone() {
            return State::Ready(Answer::Nothing);
        }
        self.spent += list.len();
        let pass = groups.permit.pass();
        let all = pass.may(Action::Describe, Kind::Cluster, CLUSTER);
        groups.found.extend(list.into_iter().filter(|g| {
            groups.states.contains(&g.state)
                && groups.types.contains(&g.kind)
                && (all || pass.may(Action::Describe, Kind::Group, &g.id))
        }));
        if more.is_some() {
            self.events.push(Event::Ask(to, Ask::ListGroups(more)));
            return State::Groups(groups);
        }
        self.write(to, groups.found.len() > HEAVY * self.piece, move || {
            let listed = groups
                .found
                .iter()
                .map(|g| ListedGroup {
                    group_id: &g.id,
                    protocol_type: &g.protocol,
                    group_state: g.state,
                    group_type: g.kind,
                })
                .collect();
            let message = ListGroupsResponse { groups: listed, ..Default::default() };
            Answer::Bytes(respond(&message, groups.request.version, groups.request.correlation).buf)
        })
    }
}
