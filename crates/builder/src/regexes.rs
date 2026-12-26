//! What the regexes tenants put in the route table may cost.
//!
//! Every path rule but the root prefix, and every `RegularExpression` header
//! value, is a regex Sōzu compiles, and each worker keeps one compiled copy
//! per frontend for as long as the frontend is held. Sōzu trusts its command
//! socket, so what one tenant may make it hold is bounded here, twice:
//! per pattern ([`RegexCache::too_large`]) and per namespace
//! ([`settle_budget`]). [`RegexCache`] remembers what compiling a pattern told,
//! so that an unchanged cluster state compiles nothing.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};

use sozu_gw_ir as ir;

use crate::gateway::grpc::MethodShape;
use crate::{
    clip, contested_key, describe_match, display_path, group_of, outranks, owner_claim_order,
    path_value, sozu_regex_refusal, FrontendSource, Group, MatchIndex, OwnerClaim, OwnerIdent,
    Problem, RouteKey, SourcedFrontend, MAX_HEADER_MATCHES_PER_HOSTNAME, MAX_LIFTED_PER_HOSTNAME,
    MESSAGE_PIECE,
};

/// The default of [`BuildConfig::max_regex_size`](crate::BuildConfig), in
/// bytes of the `regex` crate's own accounting (`RegexBuilder::size_limit`).
///
/// Measured on regex 1.13.2, anchored as Sōzu compiles it, in bytes: `\d+`
/// 5,296; `[^/]+` 1,168; `[0-9a-f]{8}` 832; a UUID spelled that way 2,880;
/// `\w+` 50,112 (Unicode classes are what costs); `/api/v\d+/users/\w+`
/// 55,680; five `[\w-]+` segments 250,368; the rule of a literal path 32 bytes
/// per byte of the path, so 131,600 for 4 KiB and 262,672 for 8 KiB. Counted
/// repetitions of a Unicode class are what the bound is for: `\w{8}` takes
/// 399,648 and still fits, `\w{32}` 1.6 MB, `\w{190}` 9.5 MB and 54 ms per
/// compilation. A compiled regex takes 1.1 to 1.5 times the figure in memory.
pub const DEFAULT_MAX_REGEX_SIZE: usize = 512 * 1024;

/// The default of
/// [`BuildConfig::namespace_regex_budget`](crate::BuildConfig), in the same
/// unit. It holds 16,384 frontends on ordinary paths ([`COST_STEP`] each, up
/// to some 45 bytes of path), that is 8,192 paths served over both HTTP and
/// HTTPS. Measured on Sōzu 2.3.7, per worker: spent on 73 `\w{8}` paths it
/// takes 40 MiB; 4,000 ordinary paths, a quarter of it, take 37 MiB, the route
/// entries included, so some 150 MiB for all of it.
pub const DEFAULT_NAMESPACE_REGEX_BUDGET: usize = 32 * 1024 * 1024;

/// The least a regex is charged, and the first rung of the cost ladder
/// ([`RegexCache::cost`]). The `regex` crate accounts 0.5 to 2 KB for a short
/// path, but the smallest compiled regex holds 2.4 KB and most hold 3 to 8.
const COST_STEP: usize = 2048;

/// The `regex` crate's default size limit, the one Sōzu compiles under.
const SOZU_SIZE_LIMIT: usize = 10 * (1 << 20);

/// What compiling each pattern in use told, kept from one build to the next
/// by the caller of [`build_with`](crate::build_with).
///
/// Plain memory, and never a verdict of its own: it records facts of a
/// pattern alone (whether Sōzu refuses it, size limits it is known to compile
/// under or not), and the bounds of the build at hand are applied to them, so
/// a build answers the same whatever the cache holds. An entry no build used
/// since the last one is dropped, so it holds what the current objects spell.
#[derive(Default)]
pub struct RegexCache {
    patterns: HashMap<String, Known>,
    /// The build under way, to tell the entries it used.
    pass: u64,
    /// [`BuildConfig::max_regex_size`](crate::BuildConfig) of that build.
    max_size: usize,
    compilations: u64,
}

/// What is known of one pattern.
struct Known {
    pass: u64,
    /// Why Sōzu refuses it ([`sozu_regex_refusal`]), once looked at.
    refusal: Option<Option<String>>,
    /// The largest size limit its anchored form is known not to compile
    /// under, and the smallest it is known to.
    over: usize,
    fits: usize,
    /// It, compiled, once [`RegexCache::accepts`] needed it; `None` inside
    /// when it does not compile.
    compiled: Option<Option<regex::bytes::Regex>>,
}

/// `pattern` as Sōzu holds it: against the whole value.
fn anchored(pattern: &str) -> String {
    format!("\\A(?:{pattern})\\z")
}

impl RegexCache {
    /// Start a build bounding each pattern to `max_size` bytes, 0 for none.
    pub(crate) fn begin(&mut self, max_size: usize) {
        self.pass += 1;
        self.max_size = max_size;
    }

    /// End it: forget the patterns it did not use.
    pub(crate) fn end(&mut self) {
        let pass = self.pass;
        self.patterns.retain(|_, known| known.pass == pass);
    }

    /// How many times this cache has had a pattern compiled so far.
    pub fn compilations(&self) -> u64 {
        self.compilations
    }

    /// How many patterns it holds.
    pub fn len(&self) -> usize {
        self.patterns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    fn known(&mut self, pattern: &str) -> (&mut Known, &mut u64) {
        if !self.patterns.contains_key(pattern) {
            self.patterns.insert(
                pattern.to_string(),
                Known {
                    pass: 0,
                    refusal: None,
                    over: 0,
                    fits: usize::MAX,
                    compiled: None,
                },
            );
        }
        let known = self
            .patterns
            .get_mut(pattern)
            .expect("inserted above when absent");
        known.pass = self.pass;
        (known, &mut self.compilations)
    }

    /// Why Sōzu would refuse `pattern`, if it would ([`sozu_regex_refusal`]).
    pub(crate) fn sozu_refusal(&mut self, pattern: &str) -> Option<String> {
        let (known, compilations) = self.known(pattern);
        if known.refusal.is_none() {
            *compilations += 1;
            let refusal = sozu_regex_refusal(pattern);
            if refusal.is_none() {
                known.fits = known.fits.min(SOZU_SIZE_LIMIT);
            }
            known.refusal = Some(refusal);
        }
        known.refusal.clone().flatten()
    }

    /// Whether `pattern`, anchored, compiles within `limit` bytes.
    fn fits(&mut self, pattern: &str, limit: usize) -> bool {
        let (known, compilations) = self.known(pattern);
        if limit >= known.fits {
            return true;
        }
        if limit <= known.over {
            return false;
        }
        *compilations += 1;
        let fits = regex::bytes::RegexBuilder::new(&anchored(pattern))
            .size_limit(limit)
            .build()
            .is_ok();
        if fits {
            known.fits = limit;
        } else {
            known.over = limit;
        }
        fits
    }

    /// The bound on one pattern when `pattern`, which Sōzu accepts
    /// ([`Self::sozu_refusal`]), is over it.
    pub(crate) fn too_large(&mut self, pattern: &str) -> Option<usize> {
        let limit = self.max_size;
        (limit > 0 && !self.fits(pattern, limit)).then_some(limit)
    }

    /// What `pattern`, already admitted, counts for in a namespace's budget:
    /// the smallest rung it compiles within of a fixed ladder, four rungs per
    /// doubling from [`COST_STEP`]. The `regex` crate tells whether a pattern
    /// fits a limit, not its size, and a fixed ladder gives one answer
    /// whatever was asked of the pattern before, within a quarter above it.
    pub(crate) fn cost(&mut self, pattern: &str) -> usize {
        let mut octave = COST_STEP;
        if self.fits(pattern, octave) {
            return octave;
        }
        while octave < SOZU_SIZE_LIMIT && !self.fits(pattern, 2 * octave) {
            octave *= 2;
        }
        let quarter = octave / 4;
        (5..8)
            .map(|quarters| quarters * quarter)
            .find(|&rung| self.fits(pattern, rung))
            .unwrap_or(2 * octave)
    }

    /// Whether `value` meets `pattern` as Sōzu matches it, over the value's
    /// bytes and whole. `true` for a pattern that does not compile (never
    /// admitted anyway): it cannot rule a meeting out.
    pub(crate) fn accepts(&mut self, pattern: &str, value: &str) -> bool {
        let (known, compilations) = self.known(pattern);
        known
            .compiled
            .get_or_insert_with(|| {
                *compilations += 1;
                regex::bytes::Regex::new(&anchored(pattern)).ok()
            })
            .as_ref()
            .is_none_or(|regex| regex.is_match(value.as_bytes()))
    }
}

/// A match [`settle_budget`] leaves out: every frontend of it, on one route
/// parent or Ingress.
pub(crate) struct BudgetRefusal {
    pub(crate) source: FrontendSource,
    pub(crate) origin: MatchIndex,
    pub(crate) problem: Problem,
    /// Why the match was to be answered `UNAVAILABLE`
    /// ([`SourcedFrontend::unavailable`]): its whole parent is left out then.
    pub(crate) unavailable: Option<&'static str>,
}

/// What [`settle_budget`] leaves.
#[derive(Default)]
pub(crate) struct Settled {
    /// The frontends kept, in the order given.
    pub(crate) frontends: Vec<SourcedFrontend>,
    /// The matches left out everywhere.
    pub(crate) refusals: Vec<BudgetRefusal>,
    /// What to report of the header matches left out on one hostname, as
    /// [`arbitrate_frontends`](crate::arbitrate_frontends) reports the ones it
    /// skips.
    pub(crate) reports: Vec<(FrontendSource, Problem, Option<&'static str>)>,
}

/// Hold each namespace to `budget` bytes of compiled regexes (0: no bound),
/// and leave out what does not fit.
///
/// A namespace answers for the frontends its own objects bring, each being one
/// compiled copy in Sōzu:
/// - first every match, for its path rule and each regex header value
///   ([`RegexCache::cost`]), in the order route keys are arbitrated in: oldest
///   object first, then `namespace/name`, then the object's own rule order. So
///   what is left out never follows input order, and no newer object takes the
///   room of an older one here. A match is charged whole, over all its
///   hostnames and listeners, and left out whole when it does not fit what is
///   left; a later, smaller one still may. A route key the namespace was
///   already charged for is one frontend however often it is repeated;
/// - then, with what is left and in the same order, the copies of plain routes
///   a header match needs above it ([`settle_copies`]).
///
/// Nothing charged is given back when what it was for is left out, here or by
/// arbitration later: a frontend that then takes its place (an identical one,
/// a header match past the per-hostname cap) was charged on its own, so what
/// is programmed never exceeds what was charged.
///
/// A match answered `UNAVAILABLE` cannot be left out alone, since its calls
/// would reach another rule: its whole parent is
/// ([`Problem::UnavailableMatchRefused`]).
pub(crate) fn settle_budget(
    frontends: Vec<SourcedFrontend>,
    claims: &BTreeMap<OwnerIdent, OwnerClaim>,
    budget: usize,
    regexes: &mut RegexCache,
) -> Settled {
    if budget == 0 {
        return Settled {
            frontends,
            ..Settled::default()
        };
    }
    let order = owner_claim_order(&frontends, claims);
    let mut spent: BTreeMap<&str, usize> = BTreeMap::new();
    // What each namespace was charged for each route key. Two frontends of one
    // key may cost apart (a regex path can spell the header matches of
    // another), and either may be the one programmed: the dearest counts.
    let mut charged: BTreeMap<&str, BTreeMap<RouteKey, usize>> = BTreeMap::new();
    let mut left_out = vec![false; frontends.len()];
    let mut refused_parents: BTreeSet<&FrontendSource> = BTreeSet::new();
    let mut refusals = Vec::new();
    let same_match = |a: &usize, b: &usize| {
        let (a, b) = (&frontends[*a], &frontends[*b]);
        a.origin == b.origin && a.source == b.source
    };
    for unit in order.chunk_by(same_match) {
        let first = &frontends[unit[0]];
        if refused_parents.contains(&first.source) {
            continue;
        }
        let namespace = namespace_of(&first.source);
        let spent = spent.entry(namespace).or_default();
        let charged = charged.entry(namespace).or_default();
        // The path and the header matches are the match's own: one cost for
        // every hostname and listener.
        let each = path_cost(&first.frontend, regexes)
            .saturating_add(headers_cost(&first.frontend, regexes));
        let mut keys: BTreeSet<RouteKey> = BTreeSet::new();
        let mut cost = 0usize;
        for &index in unit {
            let key = contested_key(&frontends[index].frontend);
            let before = charged.get(&key).copied().unwrap_or_default();
            if each > before && keys.insert(key) {
                cost = cost.saturating_add(each - before);
            }
        }
        if cost <= budget - *spent {
            *spent += cost;
            charged.extend(keys.into_iter().map(|key| (key, each)));
            continue;
        }
        for &index in unit {
            left_out[index] = true;
        }
        if first.unavailable.is_some() {
            refused_parents.insert(&first.source);
        }
        refusals.push(BudgetRefusal {
            source: first.source.clone(),
            origin: first.origin,
            problem: Problem::RegexBudgetExceeded {
                what: describe(first),
                namespace: namespace.to_string(),
                budget,
            },
            unavailable: first.unavailable,
        });
    }
    if !refused_parents.is_empty() {
        for (index, sf) in frontends.iter().enumerate() {
            left_out[index] |= refused_parents.contains(&sf.source);
        }
    }
    let reports = settle_copies(
        &frontends,
        &order,
        &mut left_out,
        budget,
        &mut spent,
        regexes,
    );
    let frontends = frontends
        .into_iter()
        .zip(left_out)
        .filter_map(|(sf, left_out)| (!left_out).then_some(sf))
        .collect();
    Settled {
        frontends,
        refusals,
        reports,
    }
}

/// Charge each header match the copies
/// [`lift_header_matches`](crate::lift_header_matches) may add above it, each
/// with the regex of the plain route's path and the header match's own values,
/// and leave it out on the hostname where they do not fit what its namespace
/// has left (`spent` out of `budget`).
///
/// The header match pays, never the plain route: the copies exist for it, and
/// the plain route is often another namespace's, which must not lose a route
/// to patterns it did not write. It is left out on that hostname alone, as
/// where it would take more than [`MAX_LIFTED_PER_HOSTNAME`] copies, so the
/// routes of one hostname never cost it another. A header match answered
/// `UNAVAILABLE` takes its route off that hostname with it, as in
/// [`arbitrate_frontends`](crate::arbitrate_frontends).
///
/// An upper bound: which header matches and copies are programmed is only
/// settled later, so every plain route that outranks a header match counts
/// for a copy, but no more than the costliest [`MAX_LIFTED_PER_HOSTNAME`] per
/// namespace, listener and hostname.
fn settle_copies<'a>(
    frontends: &'a [SourcedFrontend],
    order: &[usize],
    left_out: &mut [bool],
    budget: usize,
    spent: &mut BTreeMap<&'a str, usize>,
    regexes: &mut RegexCache,
) -> Vec<(FrontendSource, Problem, Option<&'static str>)> {
    // A regex path is neither copied nor copied above.
    let header_matches: Vec<usize> = order
        .iter()
        .copied()
        .filter(|&index| {
            let f = &frontends[index].frontend;
            !left_out[index]
                && !f.header_matches.is_empty()
                && !matches!(f.path, ir::PathMatch::Regex(_))
        })
        .collect();
    let mut reports = Vec::new();
    if header_matches.is_empty() {
        return reports;
    }
    let mut hostnames: BTreeMap<Group, PlainRoutes> = header_matches
        .iter()
        .map(|&index| (group_of(&frontends[index].frontend), PlainRoutes::default()))
        .collect();
    for (index, sf) in frontends.iter().enumerate() {
        let f = &sf.frontend;
        if left_out[index]
            || !f.header_matches.is_empty()
            || matches!(f.path, ir::PathMatch::Regex(_))
        {
            continue;
        }
        if let Some(plain) = hostnames.get_mut(&group_of(f)) {
            if plain.keys.insert(contested_key(f)) {
                let cost = path_cost(f, regexes);
                plain.costliest = plain.costliest.max(cost);
                plain.routes.push((f, cost));
            }
        }
    }

    // An identical header match of the namespace shares the answer: it is one
    // frontend with the same copies.
    let mut settled: BTreeMap<(&str, RouteKey), bool> = BTreeMap::new();
    let mut refused_on: BTreeSet<(Group, &FrontendSource)> = BTreeSet::new();
    for index in header_matches {
        let sf = &frontends[index];
        let group = group_of(&sf.frontend);
        if sf.unavailable.is_some() && refused_on.contains(&(group.clone(), &sf.source)) {
            continue;
        }
        let namespace = namespace_of(&sf.source);
        let plain = hostnames
            .get_mut(&group)
            .expect("made for every header match above");
        let fits = *settled
            .entry((namespace, contested_key(&sf.frontend)))
            .or_insert_with(|| {
                let spent = spent.entry(namespace).or_default();
                let headers = headers_cost(&sf.frontend, regexes);
                match plain.charge(namespace, &sf.frontend, headers, budget - *spent) {
                    Some(cost) => {
                        *spent += cost;
                        true
                    }
                    None => false,
                }
            });
        if fits {
            continue;
        }
        left_out[index] = true;
        let hostname = &sf.frontend.hostname;
        let problem = Problem::HeaderMatchCopiesOverBudget {
            hostname: hostname.clone(),
            header_match: clip(&describe_match(&sf.frontend), MESSAGE_PIECE).into_owned(),
            namespace: namespace.to_string(),
            budget,
        };
        if sf.unavailable.is_some() {
            reports.push((
                sf.source.clone(),
                Problem::UnavailableMatchUnordered {
                    hostname: hostname.clone(),
                    cause: problem.to_string(),
                },
                Some("UnsupportedValue"),
            ));
            refused_on.insert((group, &sf.source));
        } else {
            reports.push((sf.source.clone(), problem, None));
        }
    }
    if !refused_on.is_empty() {
        for (index, sf) in frontends.iter().enumerate() {
            left_out[index] |= refused_on.contains(&(group_of(&sf.frontend), &sf.source));
        }
    }
    reports
}

/// What the path rule of `f` counts for: nothing for the root prefix.
fn path_cost(f: &ir::Frontend, regexes: &mut RegexCache) -> usize {
    match f.sozu_rule() {
        ir::SozuPathRule::Prefix(_) => 0,
        ir::SozuPathRule::Regex(p) | ir::SozuPathRule::RegexPath(p) => regexes.cost(&p),
    }
}

/// What the header values of `f` count for.
fn headers_cost(f: &ir::Frontend, regexes: &mut RegexCache) -> usize {
    f.header_matches
        .iter()
        .map(|h| match &h.kind {
            ir::HeaderMatchKind::Exact(_) => 0,
            ir::HeaderMatchKind::Regex(pattern) => regexes.cost(pattern),
        })
        .sum()
}

/// The match a frontend comes from, as a report names it.
fn describe(sf: &SourcedFrontend) -> String {
    let what = match &sf.grpc {
        Some(shape) => describe_method(shape),
        None => format!("path {:?}", display_path(path_value(&sf.frontend.path))),
    };
    if sf.frontend.header_matches.is_empty() {
        what
    } else {
        format!("{what} with header matches")
    }
}

fn describe_method(shape: &MethodShape) -> String {
    format!(
        "gRPC method match {:?}",
        clip(&shape.describe(), MESSAGE_PIECE)
    )
}

fn namespace_of(source: &FrontendSource) -> &str {
    match source {
        FrontendSource::Ingress { namespace, .. } | FrontendSource::Route { namespace, .. } => {
            namespace
        }
    }
}

/// The plain routes of one listener and hostname a header match there may need
/// copies of, and the copies charged so far.
#[derive(Default)]
struct PlainRoutes<'a> {
    /// Each with the cost of its path, one per route key.
    routes: Vec<(&'a ir::Frontend, usize)>,
    keys: BTreeSet<RouteKey>,
    /// The largest of those costs.
    costliest: usize,
    /// By namespace, the copies its header matches were charged, and how many
    /// of its header matches were weighed against every plain route.
    charged: BTreeMap<&'a str, (Copies, usize)>,
}

impl<'a> PlainRoutes<'a> {
    /// Charge `namespace` the copies header match `p` needs, whose values cost
    /// `headers`: what they add to its bill, or `None`, with nothing charged,
    /// when that is more than `room`.
    ///
    /// Past [`MAX_HEADER_MATCHES_PER_HOSTNAME`] header matches of a namespace,
    /// each more is charged for the costliest copies it could need rather than
    /// weighed: only that many are programmed, and a tenant sets both how many
    /// it has and how many plain routes each would be weighed against.
    fn charge(
        &mut self,
        namespace: &'a str,
        p: &ir::Frontend,
        headers: usize,
        room: usize,
    ) -> Option<usize> {
        let (copies, weighed) = self.charged.entry(namespace).or_default();
        let mut with = copies.clone();
        let mut cost = 0usize;
        let mut add = |path: usize| {
            cost = cost.saturating_add(with.add(path.saturating_add(headers)));
            cost <= room
        };
        let fits = if *weighed < MAX_HEADER_MATCHES_PER_HOSTNAME {
            *weighed += 1;
            self.routes
                .iter()
                .filter(|(u, _)| outranks(u, p))
                .all(|(_, path)| add(*path))
        } else {
            (0..self.routes.len().min(MAX_LIFTED_PER_HOSTNAME)).all(|_| add(self.costliest))
        };
        if !fits {
            return None;
        }
        *copies = with;
        Some(cost)
    }
}

/// The costs of the [`MAX_LIFTED_PER_HOSTNAME`] costliest copies one listener
/// and hostname may get, the cheapest on top.
#[derive(Clone, Default)]
struct Copies(BinaryHeap<Reverse<usize>>);

impl Copies {
    /// Count one more copy, and return what it adds to the sum.
    fn add(&mut self, cost: usize) -> usize {
        self.0.push(Reverse(cost));
        if self.0.len() <= MAX_LIFTED_PER_HOSTNAME {
            return cost;
        }
        let Reverse(least) = self.0.pop().expect("one was just pushed");
        cost - least
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The size a pattern is charged is read off a fixed ladder, whatever
    /// limits it was tried against before: a cost that followed the questions
    /// would let the cache decide who fits.
    #[test]
    fn a_cost_does_not_depend_on_what_was_asked_before() {
        for pattern in [r"/a", r"/\w+", r"/[\w-]+/[\w-]+/[\w-]+", r"/\w{8}"] {
            let mut fresh = RegexCache::default();
            assert_eq!(fresh.sozu_refusal(pattern), None);
            let cost = fresh.cost(pattern);
            for asked in [1, 700, 3000, 50_000, 60_000, 151_000, 500_000, 2_000_000] {
                let mut cache = RegexCache::default();
                assert_eq!(cache.sozu_refusal(pattern), None);
                cache.fits(pattern, asked);
                assert_eq!(cache.cost(pattern), cost, "{pattern} after {asked}");
            }
            let mut size = RegexCache::default();
            assert!(size.fits(pattern, cost), "{pattern} fits its cost {cost}");
            assert!(
                cost == COST_STEP || !size.fits(pattern, cost * 3 / 4),
                "{pattern} is charged {cost}, far over its size"
            );
        }
    }

    /// Past the header matches a hostname may have, a namespace's others are
    /// not weighed against every plain route, and are charged no less for it.
    #[test]
    fn header_matches_past_the_cap_are_charged_unweighed() {
        let frontend = |path: String, value: Option<usize>| ir::Frontend {
            hostname: "a.example.com".to_string(),
            path: ir::PathMatch::Prefix(path),
            method: None,
            header_matches: value
                .map(|value| ir::HeaderMatch {
                    name: "x-id".to_string(),
                    kind: ir::HeaderMatchKind::Exact(value.to_string()),
                })
                .into_iter()
                .collect(),
            cluster_id: None,
            tls: false,
            listener: "0.0.0.0:80".parse().unwrap(),
            path_only: false,
            filters: Default::default(),
        };
        let routes: Vec<ir::Frontend> = (0..100).map(|i| frontend(format!("/{i}"), None)).collect();
        let mut plain = PlainRoutes {
            routes: routes.iter().map(|f| (f, COST_STEP)).collect(),
            costliest: COST_STEP,
            ..Default::default()
        };
        let most = MAX_LIFTED_PER_HOSTNAME * (COST_STEP + 100);
        for i in 0..2 * MAX_HEADER_MATCHES_PER_HOSTNAME {
            let p = frontend("/".to_string(), Some(i));
            let weighed = i.min(MAX_HEADER_MATCHES_PER_HOSTNAME);
            assert_eq!(plain.charged.get("demo").map_or(0, |c| c.1), weighed);
            // The costliest copies the hostname can hold, charged once.
            let headers = if i < MAX_HEADER_MATCHES_PER_HOSTNAME {
                0
            } else {
                100
            };
            let cost = plain.charge("demo", &p, headers, most);
            let expected = match i {
                0 => MAX_LIFTED_PER_HOSTNAME * COST_STEP,
                MAX_HEADER_MATCHES_PER_HOSTNAME => MAX_LIFTED_PER_HOSTNAME * 100,
                _ => 0,
            };
            assert_eq!(cost, Some(expected), "header match {i}");
        }
        let p = frontend("/".to_string(), Some(0));
        assert_eq!(
            plain.charge("other", &p, 0, 63 * COST_STEP),
            None,
            "no room"
        );
    }

    /// The figures [`DEFAULT_MAX_REGEX_SIZE`] rests on: what an ordinary route
    /// table spells is admitted, a large counted repetition of a Unicode class
    /// is not.
    #[test]
    fn the_default_bound_admits_ordinary_patterns() {
        let mut cache = RegexCache::default();
        cache.begin(DEFAULT_MAX_REGEX_SIZE);
        let literal = regex::escape(&format!("/{}", "segment/".repeat(1024)));
        for pattern in [
            r"\w+",
            r"[^/]+",
            r"\d+",
            r"[0-9a-f]{8}",
            r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
            r"/api/v\d+/users/\w+",
            r"/[\w-]+/[\w-]+/[\w-]+/[\w-]+/[\w-]+",
            &format!("^{literal}(?:[/?](?-u:.*))?$"),
        ] {
            assert_eq!(cache.sozu_refusal(pattern), None);
            assert_eq!(cache.too_large(pattern), None, "{pattern:.60}");
        }
        for pattern in [r"/0\w{190}", r"/\w{1,64}", r"^/(?:s0\w{60})/(?:m\w{60})$"] {
            assert_eq!(cache.sozu_refusal(pattern), None, "Sōzu takes {pattern}");
            assert_eq!(cache.too_large(pattern), Some(DEFAULT_MAX_REGEX_SIZE));
        }
        cache.begin(0);
        assert_eq!(cache.too_large(r"/0\w{190}"), None, "0 is no bound");
    }
}
