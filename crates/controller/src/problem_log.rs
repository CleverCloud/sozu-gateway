//! The controller log's view of reported problems.
//!
//! Every reconcile derives every [`Problem`] again, whether a watch event, the
//! resync or the retry of a failed apply started it, and a tenant sets how
//! many problems an object has. Logging them all on every pass would let one
//! broken object push everything else out of a log that Kubernetes rotates by
//! size. A problem is therefore logged at `warn` on the pass where it
//! appears, and only counted, at `debug`, while it stays.
//!
//! The memory of the previous pass is this module's own rather than the one
//! [`crate::events`] keeps: what was logged must not depend on what the
//! apiserver was told.

use std::collections::hash_map::RandomState;
use std::collections::HashSet;
use std::hash::BuildHasher;

use sozu_gw_builder::{clip, BuildOutput, Problem};
use tracing::{debug, warn};

/// The problems logged for one object on one pass, at most; the others are
/// counted. They are remembered like the logged ones: logging the next few on
/// every pass would only spread the flood over time.
const LOGGED_PER_OBJECT: usize = 10;

/// The most one logged message takes, in bytes: what `Problem`'s `Display`
/// holds it to, which escaping can grow it past.
const LOGGED_MESSAGE_MAX: usize = 900;

/// The object a problem is logged for.
#[derive(Hash)]
struct Object<'a> {
    kind: &'static str,
    namespace: &'a str,
    name: &'a str,
    /// An object deleted and created again under its name is another one.
    uid: Option<&'a str>,
}

/// The Gateway a route's problem is towards, as `(namespace, name)`.
type Towards<'a> = Option<(&'a str, &'a str)>;

/// Logs the problems that are new since the previous pass.
#[derive(Default)]
pub struct ProblemLog {
    /// One hash per problem of the previous pass, over its object and its
    /// message: a tenant sets how many there are, so none is kept whole.
    seen: HashSet<u64>,
    /// Seeded at random, so that nobody can choose two problems that collide.
    hasher: RandomState,
}

impl ProblemLog {
    /// Log every problem of `out` that the previous pass did not have, then
    /// remember this pass as the baseline.
    pub fn log_new(&mut self, out: &BuildOutput) {
        let mut pass = Pass {
            previous: self,
            current: HashSet::new(),
            unchanged: 0,
        };
        for r in &out.results {
            pass.log_object(
                "ingress",
                Object {
                    kind: "Ingress",
                    namespace: &r.namespace,
                    name: &r.name,
                    uid: r.uid.as_deref(),
                },
                r.problems.iter().map(|p| (None, p)),
            );
        }
        for g in &out.gateways {
            pass.log_object(
                "gateway",
                Object {
                    kind: "Gateway",
                    namespace: &g.namespace,
                    name: &g.name,
                    uid: g.uid.as_deref(),
                },
                g.problems.iter().map(|p| (None, p)),
            );
        }
        for route in &out.routes {
            // All parents at once: the cap is the route's, whatever the number
            // of Gateways it names.
            pass.log_object(
                "route",
                Object {
                    kind: route.kind.as_str(),
                    namespace: &route.namespace,
                    name: &route.name,
                    uid: route.uid.as_deref(),
                },
                route.parents.iter().flat_map(|parent| {
                    let gateway = (
                        parent.gateway_namespace.as_str(),
                        parent.gateway_name.as_str(),
                    );
                    parent.problems.iter().map(move |p| (Some(gateway), p))
                }),
            );
        }
        let Pass {
            current, unchanged, ..
        } = pass;
        if unchanged > 0 {
            debug!(unchanged, "problems unchanged since the previous pass");
        }
        self.seen = current;
    }
}

/// One pass over a build output.
struct Pass<'a> {
    previous: &'a ProblemLog,
    current: HashSet<u64>,
    unchanged: usize,
}

impl Pass<'_> {
    /// `what` opens the log message, `"{what} has problems"`.
    fn log_object<'p>(
        &mut self,
        what: &str,
        object: Object<'_>,
        problems: impl Iterator<Item = (Towards<'p>, &'p Problem)>,
    ) {
        let mut new = 0;
        for (towards, problem) in problems {
            let message = problem.to_string();
            let key = self
                .previous
                .hasher
                .hash_one((&object, towards, problem.reason(), &message));
            if !self.current.insert(key) {
                // Told already on this pass: two rules with the same fault, or
                // one Gateway named by several parentRefs.
                continue;
            }
            if self.previous.seen.contains(&key) {
                self.unchanged += 1;
                continue;
            }
            new += 1;
            if new > LOGGED_PER_OBJECT {
                continue;
            }
            warn!(
                kind = object.kind,
                namespace = %object.namespace,
                name = %object.name,
                gateway_namespace = towards.map(|(namespace, _)| tracing::field::display(namespace)),
                gateway = towards.map(|(_, name)| tracing::field::display(name)),
                reason = problem.reason(),
                problem = %one_line(&message),
                "{what} has problems"
            );
        }
        if new > LOGGED_PER_OBJECT {
            warn!(
                kind = object.kind,
                namespace = %object.namespace,
                name = %object.name,
                not_logged = new - LOGGED_PER_OBJECT,
                "{what} has more new problems than are logged"
            );
        }
    }
}

/// `message` as one bounded line. A message can quote text that spans lines (a
/// regex compile error does) or that a tenant wrote, and the log writes a
/// `Display` value's line breaks as they are: escaped here, none can pass for
/// a log line of its own. Quotes and backslashes stay readable.
fn one_line(message: &str) -> String {
    let mut line = String::with_capacity(message.len());
    for c in message.chars() {
        match c {
            '"' | '\'' | '\\' => line.push(c),
            _ => line.extend(c.escape_debug()),
        }
    }
    clip(&line, LOGGED_MESSAGE_MAX).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sozu_gw_builder::{IngressResult, RouteKind, RouteParentResult, RouteResult};
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The lines one pass writes, down to `debug`, as the text format does.
    fn pass(log: &mut ProblemLog, out: &BuildOutput) -> Vec<String> {
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || log.log_new(out));
        let bytes = captured.0.lock().unwrap().clone();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|l| l.trim_start().to_string())
            .collect()
    }

    fn missing(service: &str) -> Problem {
        Problem::ServiceNotFound {
            service: service.into(),
        }
    }

    fn output(problems: Vec<Problem>) -> BuildOutput {
        BuildOutput {
            ir: Default::default(),
            results: vec![IngressResult {
                namespace: "demo".into(),
                name: "web".into(),
                uid: Some("uid-1".into()),
                problems,
            }],
            gateway_classes: vec![],
            gateways: vec![],
            routes: vec![],
            backend_tls_policies: vec![],
            referenced_services: Default::default(),
        }
    }

    fn parent(gateway: &str, section: &str, problems: Vec<Problem>) -> RouteParentResult {
        RouteParentResult {
            gateway_namespace: "infra".into(),
            gateway_name: gateway.into(),
            section_name: Some(section.into()),
            port: None,
            accepted: true,
            accepted_reason: "Accepted",
            resolved_refs: false,
            resolved_refs_reason: "BackendNotFound",
            problems,
            dropped_rules: vec![],
        }
    }

    fn warnings(lines: &[String]) -> Vec<&String> {
        lines.iter().filter(|l| l.starts_with("WARN")).collect()
    }

    #[test]
    fn a_problem_is_logged_when_it_appears_and_counted_while_it_stays() {
        let mut log = ProblemLog::default();
        let broken = output(vec![missing("demo/api")]);

        let first = pass(&mut log, &broken);
        assert_eq!(first.len(), 1, "{first:#?}");
        for part in [
            "WARN",
            "ingress has problems",
            "kind=\"Ingress\"",
            "namespace=demo",
            "name=web",
            "reason=\"ServiceNotFound\"",
            "problem=backend Service \"demo/api\" not found",
        ] {
            assert!(first[0].contains(part), "{part}: {}", first[0]);
        }

        let second = pass(&mut log, &broken);
        assert_eq!(second.len(), 1, "{second:#?}");
        assert!(second[0].starts_with("DEBUG"), "{}", second[0]);
        assert!(second[0].contains("unchanged=1"), "{}", second[0]);

        // Beside one that stays, only the one that appears is logged.
        let third = pass(
            &mut log,
            &output(vec![missing("demo/api"), missing("demo/db")]),
        );
        let warned = warnings(&third);
        assert_eq!(warned.len(), 1, "{third:#?}");
        assert!(warned[0].contains("demo/db"), "{}", warned[0]);

        // Solved, then back: a new occurrence.
        assert!(pass(&mut log, &output(vec![])).is_empty());
        assert_eq!(warnings(&pass(&mut log, &broken)).len(), 1);
    }

    /// The baseline is per object: the same fault on another object, or on one
    /// created again under the same name, is new.
    #[test]
    fn the_same_problem_on_another_object_is_new() {
        let mut log = ProblemLog::default();
        let mut out = output(vec![missing("demo/api")]);
        assert_eq!(warnings(&pass(&mut log, &out)).len(), 1);

        out.results[0].uid = Some("uid-2".into());
        assert_eq!(warnings(&pass(&mut log, &out)).len(), 1);

        let mut other = out.results[0].clone();
        other.name = "other".into();
        out.results.push(other);
        let lines = pass(&mut log, &out);
        let warned = warnings(&lines);
        assert_eq!(warned.len(), 1, "{lines:#?}");
        assert!(warned[0].contains("name=other"), "{}", warned[0]);
    }

    #[test]
    fn an_object_logs_a_bounded_number_of_problems_per_pass() {
        let mut log = ProblemLog::default();
        let many = |n: usize| output((0..n).map(|i| missing(&format!("demo/s{i}"))).collect());

        let lines = pass(&mut log, &many(LOGGED_PER_OBJECT));
        assert_eq!(lines.len(), LOGGED_PER_OBJECT, "{lines:#?}");

        let mut log = ProblemLog::default();
        let lines = pass(&mut log, &many(5_000));
        assert_eq!(lines.len(), LOGGED_PER_OBJECT + 1, "{lines:#?}");
        let last = lines.last().unwrap();
        assert!(last.starts_with("WARN"), "{last}");
        assert!(last.contains("not_logged=4990"), "{last}");

        // Those left out are not new on the next pass either.
        let lines = pass(&mut log, &many(5_000));
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(lines[0].contains("unchanged=5000"), "{}", lines[0]);
    }

    /// A route's problems name the Gateway they are towards, once per Gateway
    /// whatever the number of its listeners the route names, and share one cap.
    #[test]
    fn a_route_logs_per_gateway_under_one_cap() {
        let mut out = output(vec![]);
        out.routes = vec![RouteResult {
            kind: RouteKind::HttpRoute,
            namespace: "demo".into(),
            name: "web".into(),
            uid: None,
            parents: vec![
                parent("gw-a", "http", vec![missing("demo/api")]),
                parent("gw-a", "https", vec![missing("demo/api")]),
                parent("gw-b", "http", vec![missing("demo/api")]),
            ],
        }];
        let lines = pass(&mut ProblemLog::default(), &out);
        assert_eq!(lines.len(), 2, "{lines:#?}");
        for (line, gateway) in lines.iter().zip(["gw-a", "gw-b"]) {
            for part in [
                "route has problems",
                "kind=\"HTTPRoute\"",
                "gateway_namespace=infra ",
                &format!("gateway={gateway} "),
            ] {
                assert!(line.contains(part), "{part}: {line}");
            }
        }

        let services: Vec<Problem> = (0..8).map(|i| missing(&format!("demo/s{i}"))).collect();
        out.routes[0].parents = vec![
            parent("gw-a", "http", services.clone()),
            parent("gw-b", "http", services),
        ];
        let lines = pass(&mut ProblemLog::default(), &out);
        assert_eq!(lines.len(), LOGGED_PER_OBJECT + 1, "{lines:#?}");
        assert!(lines.last().unwrap().contains("not_logged=6"), "{lines:#?}");
    }

    /// What a tenant wrote takes one line of bounded length, however long it
    /// is and whatever line breaks it holds.
    #[test]
    fn a_problem_takes_one_bounded_line() {
        let long = output(vec![Problem::InvalidPathRegex {
            path: format!("/({}", "a".repeat(1_000_000)),
            reason: "unclosed group".into(),
        }]);
        let lines = pass(&mut ProblemLog::default(), &long);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].len() < 1_200, "{} bytes", lines[0].len());

        // Escaping, too, stays within the bound.
        let lines = pass(
            &mut ProblemLog::default(),
            &output(vec![Problem::InvalidPathRegex {
                path: "/(".into(),
                reason: "regex parse error:\n\u{1}WARN forged\r\n".repeat(200),
            }]),
        );
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(
            lines[0].contains(r"parse error:\n\u{1}WARN forged\r\n"),
            "{}",
            lines[0]
        );
        assert!(lines[0].len() < 1_200, "{} bytes", lines[0].len());
    }
}
