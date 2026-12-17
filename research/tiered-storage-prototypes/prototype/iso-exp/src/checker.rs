//! Linearizability checker after Wing & Gong with Lowe's memoisation (as in
//! porcupine), generic over the sequential model.
//!
//! Two models:
//! - `linearizable`: one key as an integer register with INCR. Check each
//!   key on its own; linearizability is compositional, so results combine.
//! - `kv::linearizable`: a few keys as byte strings with GET, SET, DEL,
//!   INCR, APPEND, MGET and MSET, checked as one object, so multi-key
//!   atomicity is part of the check.
//!
//! Limits: `call`/`ret` must come from one shared clock taken before
//! invoking and after the reply. The search is exponential in the number of
//! overlapping operations, so histories are kept small (a few clients).
//! In `kv`, a command that failed with an I/O error is `Kind::Failed`: the
//! store promises it had no effect, so it is linearized as a no-op. That
//! adds no ordering constraint (a no-op fits anywhere); what it checks is
//! that every later read is explained without the failed mutation.

use std::collections::HashSet;
use std::hash::Hash;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Get(Option<i64>),
    Set(i64),
    /// `true` if the key existed.
    Del(bool),
    /// (increment, returned value)
    Incr(i64, i64),
}

#[derive(Clone, Copy, Debug)]
pub struct Op {
    pub kind: Kind,
    pub call: u64,
    pub ret: u64,
}

fn step(state: Option<i64>, kind: Kind) -> Option<Option<i64>> {
    match kind {
        Kind::Get(v) => (v == state).then_some(state),
        Kind::Set(v) => Some(Some(v)),
        Kind::Del(existed) => (existed == state.is_some()).then_some(None),
        Kind::Incr(by, got) => {
            let n = state.unwrap_or(0) + by;
            (n == got).then_some(Some(n))
        }
    }
}

/// True if some order of `ops`, consistent with real time, explains every
/// result starting from `init`.
pub fn linearizable(init: Option<i64>, ops: &[Op]) -> bool {
    check(init, ops, |o| (o.call, o.ret), |s, o| step(*s, o.kind))
}

/// The generic search. `times` gives an op's (call, return) times; `step`
/// applies an op to a state, or returns `None` if its result is impossible.
pub fn check<S: Clone + Eq + Hash, O>(
    init: S,
    ops: &[O],
    times: impl Fn(&O) -> (u64, u64),
    step: impl Fn(&S, &O) -> Option<S>,
) -> bool {
    let n = ops.len();
    // Events: (time, is_return, op). Calls sort before returns at equal time.
    let mut events: Vec<(u64, bool, usize)> = Vec::with_capacity(2 * n);
    for (i, op) in ops.iter().enumerate() {
        let (call, ret) = times(op);
        assert!(call < ret, "op {i} returns before it is called");
        events.push((call, false, i));
        events.push((ret, true, i));
    }
    events.sort();
    // Doubly linked list over events; node 0 is the head sentinel.
    let len = events.len() + 1;
    let mut next: Vec<usize> = (1..=len).collect();
    let mut prev: Vec<usize> = (0..len).map(|i| i.wrapping_sub(1)).collect();
    let mut ret_node = vec![0; n];
    for (pos, &(_, is_ret, i)) in events.iter().enumerate() {
        if is_ret {
            ret_node[i] = pos + 1;
        }
    }
    let end = len;
    let op_of = |node: usize| events[node - 1].2;
    let is_ret = |node: usize| events[node - 1].1;

    let words = n.div_ceil(64);
    let mut done = vec![0u64; words];
    let mut cache: HashSet<(Vec<u64>, S)> = HashSet::new();
    let mut stack: Vec<(usize, S)> = Vec::new();
    let mut state = init;
    let mut node = next[0];

    let unlink = |next: &mut Vec<usize>, prev: &mut Vec<usize>, x: usize| {
        let (p, q) = (prev[x], next[x]);
        next[p] = q;
        if q != end {
            prev[q] = p;
        }
    };
    let relink = |next: &mut Vec<usize>, prev: &mut Vec<usize>, x: usize| {
        let (p, q) = (prev[x], next[x]);
        next[p] = x;
        if q != end {
            prev[q] = x;
        }
    };

    loop {
        if next[0] == end {
            return true;
        }
        if node == end {
            unreachable!("ran off the list without a return");
        }
        if !is_ret(node) {
            let i = op_of(node);
            if let Some(new_state) = step(&state, &ops[i]) {
                let mut bits = done.clone();
                bits[i / 64] |= 1 << (i % 64);
                if cache.insert((bits.clone(), new_state.clone())) {
                    let old = std::mem::replace(&mut state, new_state);
                    stack.push((node, old));
                    done = bits;
                    unlink(&mut next, &mut prev, node);
                    unlink(&mut next, &mut prev, ret_node[i]);
                    node = next[0];
                    continue;
                }
            }
            node = next[node];
        } else {
            let Some((call, old)) = stack.pop() else {
                return false;
            };
            let i = op_of(call);
            relink(&mut next, &mut prev, ret_node[i]);
            relink(&mut next, &mut prev, call);
            state = old;
            done[i / 64] &= !(1 << (i % 64));
            node = next[call];
        }
    }
}

pub mod kv {
    //! Several keys as byte strings, checked as one object.

    pub type Val = Option<Vec<u8>>;

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum Kind {
        Get(usize, Val),
        Set(usize, Vec<u8>),
        Del(usize, bool),
        /// (key, increment, new value or `None` for NotInteger/Overflow)
        Incr(usize, i64, Option<i64>),
        /// (key, tail, new length)
        Append(usize, Vec<u8>, usize),
        MGet(Vec<(usize, Val)>),
        MSet(Vec<(usize, Vec<u8>)>),
        /// Failed with an I/O error: must have changed nothing.
        Failed,
    }

    #[derive(Clone, Debug)]
    pub struct Op {
        pub kind: Kind,
        pub call: u64,
        pub ret: u64,
    }

    fn parse(v: &Val) -> Option<i64> {
        match v {
            None => Some(0),
            Some(b) => std::str::from_utf8(b).ok()?.parse().ok(),
        }
    }

    pub fn step(state: &[Val], kind: &Kind) -> Option<Vec<Val>> {
        let mut s = state.to_vec();
        match kind {
            Kind::Get(k, v) => (s[*k] == *v).then_some(s),
            Kind::Set(k, v) => {
                s[*k] = Some(v.clone());
                Some(s)
            }
            Kind::Del(k, existed) => {
                let ok = s[*k].is_some() == *existed;
                s[*k] = None;
                ok.then_some(s)
            }
            Kind::Incr(k, by, got) => {
                let n = parse(&s[*k]).and_then(|c| c.checked_add(*by));
                if n != *got {
                    return None;
                }
                if let Some(n) = n {
                    s[*k] = Some(n.to_string().into_bytes());
                }
                Some(s)
            }
            Kind::Append(k, tail, len) => {
                let mut v = s[*k].take().unwrap_or_default();
                v.extend_from_slice(tail);
                let ok = v.len() == *len;
                s[*k] = Some(v);
                ok.then_some(s)
            }
            Kind::MGet(got) => got.iter().all(|(k, v)| s[*k] == *v).then_some(s),
            Kind::MSet(pairs) => {
                for (k, v) in pairs {
                    s[*k] = Some(v.clone());
                }
                Some(s)
            }
            Kind::Failed => Some(s),
        }
    }

    pub fn linearizable(init: Vec<Val>, ops: &[Op]) -> bool {
        super::check(init, ops, |o| (o.call, o.ret), |s, o| step(s, &o.kind))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(kind: Kind, call: u64, ret: u64) -> Op {
        Op { kind, call, ret }
    }

    #[test]
    fn sequential_history() {
        let h = [
            op(Kind::Set(1), 1, 2),
            op(Kind::Get(Some(1)), 3, 4),
            op(Kind::Incr(2, 3), 5, 6),
            op(Kind::Del(true), 7, 8),
            op(Kind::Get(None), 9, 10),
        ];
        assert!(linearizable(None, &h));
    }

    #[test]
    fn stale_read_after_write_is_rejected() {
        let h = [op(Kind::Set(1), 1, 2), op(Kind::Get(None), 3, 4)];
        assert!(!linearizable(None, &h));
    }

    #[test]
    fn concurrent_ops_may_reorder() {
        let h = [
            op(Kind::Set(1), 1, 10),
            op(Kind::Get(None), 2, 3),
            op(Kind::Get(Some(1)), 4, 5),
            op(Kind::Incr(10, 11), 6, 12),
        ];
        assert!(linearizable(None, &h));
    }

    #[test]
    fn lost_update_is_rejected() {
        // INCR and SET overlap; the final read shows neither order.
        let h = [
            op(Kind::Incr(10, 11), 1, 4),
            op(Kind::Set(2), 2, 3),
            op(Kind::Get(Some(10)), 5, 6),
        ];
        assert!(!linearizable(Some(1), &h));
    }

    #[test]
    fn kv_rejects_a_torn_mset_and_accepts_a_whole_one() {
        use super::kv::{self, Kind as K};
        let op = |kind, call, ret| kv::Op { kind, call, ret };
        let one = || Some(b"1".to_vec());
        let ok = [
            op(K::MSet(vec![(0, b"1".to_vec()), (1, b"1".to_vec())]), 1, 4),
            op(K::MGet(vec![(0, None), (1, None)]), 2, 3),
            op(K::MGet(vec![(0, one()), (1, one())]), 5, 6),
        ];
        assert!(kv::linearizable(vec![None, None], &ok));
        let torn = [
            op(K::MSet(vec![(0, b"1".to_vec()), (1, b"1".to_vec())]), 1, 4),
            op(K::MGet(vec![(0, one()), (1, None)]), 2, 3),
        ];
        assert!(!kv::linearizable(vec![None, None], &torn));
    }

    #[test]
    fn kv_append_and_failed_incr() {
        use super::kv::{self, Kind as K};
        let op = |kind, call, ret| kv::Op { kind, call, ret };
        let h = [
            op(K::Append(0, b"ab".to_vec(), 2), 1, 2),
            op(K::Incr(0, 1, None), 3, 4),
            op(K::Get(0, Some(b"ab".to_vec())), 5, 6),
            op(K::Set(0, b"9".to_vec()), 7, 8),
            op(K::Append(0, b"1".to_vec(), 2), 9, 10),
            op(K::Incr(0, 1, Some(92)), 11, 12),
        ];
        assert!(kv::linearizable(vec![None], &h));
        let lost = [op(K::Append(0, b"ab".to_vec(), 2), 1, 2), op(K::Get(0, None), 3, 4)];
        assert!(!kv::linearizable(vec![None], &lost));
    }

    #[test]
    fn kv_failed_mutation_must_have_no_effect() {
        use super::kv::{self, Kind as K};
        let op = |kind, call, ret| kv::Op { kind, call, ret };
        let n = |s: &str| Some(s.as_bytes().to_vec());
        let clean = [
            op(K::Set(0, b"1".to_vec()), 1, 2),
            op(K::Failed, 3, 6),
            op(K::Get(0, n("1")), 4, 5),
            op(K::Incr(0, 1, Some(2)), 7, 8),
        ];
        assert!(kv::linearizable(vec![None], &clean));
        // The failed INCR 5 was applied after all: 1 + 5 shows up.
        let applied = [op(K::Set(0, b"1".to_vec()), 1, 2), op(K::Failed, 3, 4), op(K::Get(0, n("6")), 5, 6)];
        assert!(!kv::linearizable(vec![None], &applied));
    }
}
