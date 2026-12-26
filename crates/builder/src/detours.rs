//! The Services whose addresses lead back to the gateway.
//!
//! An endpoint that is an address of another Service is not where the
//! connection ends: the cluster network takes it to that Service's own
//! endpoints. When one of them is the gateway, or an address of a Service that
//! leads to it in turn, the detour is the same loop as an endpoint that is the
//! gateway itself.
//!
//! A tenant sets how many Services, slices, addresses and ports there are and
//! how they name each other. Services are therefore followed backwards from the
//! gateway, each slice port and each Service port once: a cycle ends by itself,
//! a chain of any length is refused, and the order of the caches is irrelevant.
//!
//! Matching ports costs, at an address, its leading ports times the slices
//! naming it. Past [`MAX_LEADING_PORTS`] the ports are therefore no longer told
//! apart and the address leads back on all of them, which keeps the work linear
//! and errs on refusing.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;

use k8s_openapi::api::core::v1::{Service, ServicePort};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use sozu_gw_ir as ir;

use crate::{port_protocol, Index, OwnAddresses};

/// A port over one transport.
pub(crate) type Port = (ir::L4Protocol, u16);

/// The most ports told apart at one address, above those the gateway itself
/// advertises: a Service in front of the gateway may well carry each of these.
const MAX_LEADING_PORTS: usize = 64;

/// Where a Service or an address leads to the gateway.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Lead {
    On(Port),
    /// On every port, over both transports.
    Everywhere,
}

/// The ports on which a Service or an address leads to the gateway.
#[derive(Clone, Default)]
struct Leading {
    ports: BTreeSet<Port>,
    everywhere: bool,
}

impl Leading {
    /// Add `lead`, telling at most `most` ports apart. Returns what is new.
    fn add(&mut self, lead: Lead, most: usize) -> Option<Lead> {
        if self.everywhere {
            return None;
        }
        if let Lead::On(port) = lead {
            if !self.ports.insert(port) {
                return None;
            }
            if self.ports.len() <= most {
                return Some(lead);
            }
        }
        self.everywhere = true;
        Some(Lead::Everywhere)
    }
}

#[derive(Default)]
pub(crate) struct Detours {
    /// Address -> the Services holding it, by their rank in [`Index::services`].
    /// Several can hold one, a shared load-balancer IP for instance.
    holders: BTreeMap<IpAddr, Vec<usize>>,
    /// Where each of these addresses leads to the gateway, if anywhere.
    leading: BTreeMap<IpAddr, Leading>,
}

/// A slice listing the gateway or an address of a Service.
struct Listing<'a> {
    /// The rank of the Service it feeds.
    service: usize,
    /// Its port numbers, with the names of the slice ports carrying each.
    ports: BTreeMap<u16, Vec<&'a str>>,
}

impl Detours {
    pub(crate) fn new(
        own: &OwnAddresses,
        services: &BTreeMap<(String, String), &Service>,
        slices: &BTreeMap<(String, String), Vec<&EndpointSlice>>,
    ) -> Self {
        let addresses_of: Vec<BTreeSet<IpAddr>> = services
            .values()
            .map(|service| service_addresses(service))
            .collect();
        let mut holders: BTreeMap<IpAddr, Vec<usize>> = BTreeMap::new();
        for (rank, addresses) in addresses_of.iter().enumerate() {
            for &address in addresses {
                holders.entry(address).or_default().push(rank);
            }
        }

        let mut listings: Vec<Listing> = Vec::new();
        // Address of a Service -> the listings naming it.
        let mut naming: BTreeMap<IpAddr, Vec<usize>> = BTreeMap::new();
        // Service, transport, slice port name -> the Service's ports it feeds.
        let mut fed: BTreeMap<(usize, ir::L4Protocol, &str), Vec<u16>> = BTreeMap::new();
        // Where the listings are known to lead to the gateway, still to follow.
        let mut found: Vec<(usize, Lead)> = Vec::new();
        for (rank, (key, service)) in services.iter().enumerate() {
            let mut relevant = false;
            let unnamed = service_ports(service).any(|port| port_name(port).is_empty());
            for slice in slices.get(key).into_iter().flatten() {
                let addresses: BTreeSet<IpAddr> = slice_addresses(slice)
                    .filter(|ip| {
                        own.pods.contains(ip)
                            || own.service.contains(ip)
                            || holders.contains_key(ip)
                    })
                    .collect();
                if addresses.is_empty() {
                    continue;
                }
                relevant = true;
                let mut ports: BTreeMap<u16, Vec<&str>> = BTreeMap::new();
                for port in slice.ports.iter().flatten() {
                    let Some(number) = port.port.and_then(|n| u16::try_from(n).ok()) else {
                        continue;
                    };
                    // Paired by name, on whatever transport the slice says: the
                    // Service's is the one dialled. Where either side has no
                    // name, implementations differ in what they pair, so
                    // everything is (a Service with an unnamed port has no
                    // other).
                    let name = if unnamed { None } else { port.name.as_deref() };
                    ports.entry(number).or_default().push(name.unwrap_or(""));
                }
                let listing = listings.len();
                for (at, served) in [(&own.pods, &own.bound), (&own.service, &own.advertised)] {
                    if !addresses.is_disjoint(at) {
                        found.extend(
                            served
                                .iter()
                                .filter(|(_, number)| ports.contains_key(number))
                                .map(|&port| (listing, Lead::On(port))),
                        );
                    }
                }
                for address in addresses {
                    if holders.contains_key(&address) {
                        naming.entry(address).or_default().push(listing);
                    }
                }
                listings.push(Listing {
                    service: rank,
                    ports,
                });
            }
            if !relevant {
                continue;
            }
            for port in service_ports(service) {
                let Some((transport, number)) = transport_port(port) else {
                    continue;
                };
                fed.entry((rank, transport, "")).or_default().push(number);
                let name = port_name(port);
                if !name.is_empty() {
                    fed.entry((rank, transport, name)).or_default().push(number);
                }
            }
        }

        let most = MAX_LEADING_PORTS + own.advertised.len();
        let mut leading: BTreeMap<IpAddr, Leading> = BTreeMap::new();
        let mut services_leading = vec![Leading::default(); addresses_of.len()];
        let mut followed: BTreeSet<(usize, Lead)> = found.iter().copied().collect();
        while let Some((listing, lead)) = found.pop() {
            let Listing { service, ports } = &listings[listing];
            let names: Vec<(ir::L4Protocol, &str)> = match lead {
                Lead::On((transport, number)) => ports
                    .get(&number)
                    .into_iter()
                    .flatten()
                    .map(|&name| (transport, name))
                    .collect(),
                Lead::Everywhere => ports
                    .values()
                    .flatten()
                    .flat_map(|&name| [(ir::L4Protocol::Tcp, name), (ir::L4Protocol::Udp, name)])
                    .collect(),
            };
            for (transport, name) in names {
                // Taken out: what one name feeds is followed once.
                for number in fed.remove(&(*service, transport, name)).unwrap_or_default() {
                    let port = Lead::On((transport, number));
                    let Some(lead) = services_leading[*service].add(port, most) else {
                        continue;
                    };
                    for address in &addresses_of[*service] {
                        // Reached through another Service already, maybe.
                        let Some(lead) = leading.entry(*address).or_default().add(lead, most)
                        else {
                            continue;
                        };
                        for &next in naming.get(address).into_iter().flatten() {
                            let listed = match lead {
                                Lead::On((_, number)) => listings[next].ports.contains_key(&number),
                                Lead::Everywhere => true,
                            };
                            if listed && followed.insert((next, lead)) {
                                found.push((next, lead));
                            }
                        }
                    }
                }
            }
        }
        Self { holders, leading }
    }

    /// Whether `port` at `address` leads to the gateway through the Services
    /// holding that address.
    pub(crate) fn lead_back(&self, address: &IpAddr, port: Port) -> bool {
        self.leading
            .get(address)
            .is_some_and(|leading| leading.everywhere || leading.ports.contains(&port))
    }

    /// Add to `referenced` every Service an endpoint of one of them names an
    /// address of, and so on: whether that endpoint is a backend was read from
    /// their EndpointSlices too, so a change of them must wake the controller.
    pub(crate) fn reference_passed_through(
        &self,
        index: &Index,
        referenced: &mut BTreeSet<String>,
    ) {
        let keys: Vec<&(String, String)> = index.services.keys().collect();
        let mut next: Vec<(String, String)> = referenced
            .iter()
            .filter_map(|key| key.split_once('/'))
            .map(|(namespace, name)| (namespace.to_string(), name.to_string()))
            .collect();
        let mut followed: BTreeSet<IpAddr> = BTreeSet::new();
        while let Some(key) = next.pop() {
            let slices = index.slices.get(&key).into_iter().flatten();
            for address in slices.flat_map(|slice| slice_addresses(slice)) {
                let Some(holders) = self.holders.get(&address) else {
                    continue;
                };
                if !followed.insert(address) {
                    continue;
                }
                for &holder in holders {
                    let (namespace, name) = keys[holder];
                    if referenced.insert(format!("{namespace}/{name}")) {
                        next.push(keys[holder].clone());
                    }
                }
            }
        }
    }
}

/// An address in the form it is dialled: an IPv4-mapped IPv6 address as the
/// IPv4 one. `None` for what is no address: a headless Service's cluster IP is
/// the word "None", and an FQDN slice's addresses are hostnames.
fn canonical(address: &str) -> Option<IpAddr> {
    Some(address.parse::<IpAddr>().ok()?.to_canonical())
}

/// The cluster, external and load-balancer ingress IPs of `service`. A load
/// balancer's hostname is not resolved: the builder does no I/O.
pub(crate) fn service_addresses(service: &Service) -> BTreeSet<IpAddr> {
    let spec = service.spec.iter().flat_map(|spec| {
        spec.cluster_ip
            .iter()
            .chain(spec.cluster_ips.iter().flatten())
            .chain(spec.external_ips.iter().flatten())
    });
    let load_balancer = service
        .status
        .iter()
        .filter_map(|status| status.load_balancer.as_ref())
        .flat_map(|lb| lb.ingress.iter().flatten())
        .filter_map(|ingress| ingress.ip.as_ref());
    spec.chain(load_balancer)
        .filter_map(|address| canonical(address))
        .collect()
}

/// Every address `slice` lists, whatever the endpoint's conditions: one that is
/// not ready yet, or drains, can still be connected to, or soon will.
pub(crate) fn slice_addresses(slice: &EndpointSlice) -> impl Iterator<Item = IpAddr> + '_ {
    slice
        .endpoints
        .iter()
        .flatten()
        .flat_map(|endpoint| &endpoint.addresses)
        .filter_map(|address| canonical(address))
}

fn service_ports(service: &Service) -> impl Iterator<Item = &ServicePort> {
    service
        .spec
        .iter()
        .flat_map(|spec| spec.ports.iter().flatten())
}

fn port_name(port: &ServicePort) -> &str {
    port.name.as_deref().unwrap_or("")
}

/// `None` over SCTP, which no route dials.
fn transport_port(port: &ServicePort) -> Option<Port> {
    let transport = match port_protocol(port) {
        "TCP" => ir::L4Protocol::Tcp,
        "UDP" => ir::L4Protocol::Udp,
        _ => return None,
    };
    Some((transport, u16::try_from(port.port).ok()?))
}
