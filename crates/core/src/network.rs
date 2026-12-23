//! VPN detection that does not depend on the provider: it looks at where the kernel would send
//! traffic for the Internet right now, and whether that is a tunnel.
use std::ffi::CStr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, UdpSocket};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tunnel {
    pub interface: String,
    /// Source address on that interface.
    pub address: IpAddr,
}

/// Addresses of the interfaces that are up.
fn interface_addresses() -> Vec<(String, IpAddr)> {
    let mut out = Vec::new();
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: getifaddrs fills a list that is only read here and freed once at the end; every
    // pointer is checked, and the address family is checked before each cast.
    unsafe {
        if libc::getifaddrs(&mut head) != 0 {
            return out;
        }
        let mut cur = head;
        while let Some(ifa) = cur.as_ref() {
            cur = ifa.ifa_next;
            if ifa.ifa_addr.is_null() || ifa.ifa_flags & libc::IFF_UP as u32 == 0 {
                continue;
            }
            let ip = match i32::from((*ifa.ifa_addr).sa_family) {
                libc::AF_INET => {
                    let a = &*(ifa.ifa_addr as *const libc::sockaddr_in);
                    IpAddr::V4(Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr)))
                }
                libc::AF_INET6 => {
                    let a = &*(ifa.ifa_addr as *const libc::sockaddr_in6);
                    IpAddr::V6(Ipv6Addr::from(a.sin6_addr.s6_addr))
                }
                _ => continue,
            };
            let name = CStr::from_ptr(ifa.ifa_name).to_string_lossy().into_owned();
            out.push((name, ip));
        }
        libc::freeifaddrs(head);
    }
    out
}

/// Source address the kernel would use to reach a public address. Nothing is sent: `connect` on a
/// UDP socket only performs the route lookup, policy rules included.
fn outgoing_address() -> Option<IpAddr> {
    let lookup = |bind: &str, to: &str| {
        let s = UdpSocket::bind(bind).ok()?;
        s.connect(to).ok()?;
        Some(s.local_addr().ok()?.ip())
    };
    lookup("0.0.0.0:0", "1.1.1.1:53")
        .or_else(|| lookup("[::]:0", "[2606:4700:4700::1111]:53"))
        .filter(|ip| !ip.is_unspecified())
}

/// WireGuard, OpenVPN and every other tun/tap device. PPP is left out because it is also how some
/// ADSL and mobile connections work: it can still be chosen by hand.
fn is_tunnel(interface: &str) -> bool {
    const ARPHRD_NONE: &str = "65534";
    let sys = Path::new("/sys/class/net").join(interface);
    if sys.join("device").exists() {
        return false;
    }
    sys.join("tun_flags").exists()
        || std::fs::read_to_string(sys.join("type")).is_ok_and(|t| t.trim() == ARPHRD_NONE)
}

/// The VPN in use, if any. With `chosen`, that interface is used whatever its kind.
pub fn active_vpn(chosen: Option<&str>) -> Option<Tunnel> {
    let addresses = interface_addresses();
    if let Some(name) = chosen {
        let of = |v4: bool| {
            addresses
                .iter()
                .find(|(n, ip)| n == name && ip.is_ipv4() == v4)
                .map(|(_, ip)| *ip)
        };
        return Some(Tunnel {
            interface: name.to_string(),
            address: of(true).or_else(|| of(false))?,
        });
    }
    let out = outgoing_address()?;
    let (interface, address) = addresses
        .into_iter()
        .find(|(name, ip)| *ip == out && is_tunnel(name))?;
    Some(Tunnel { interface, address })
}

/// Interfaces to offer when the VPN is chosen by hand.
pub fn interface_names() -> Vec<String> {
    let mut names: Vec<String> = interface_addresses()
        .into_iter()
        .map(|(name, _)| name)
        .filter(|n| n != "lo")
        .collect();
    names.sort();
    names.dedup();
    names
}

/// A proxy on this computer cannot be reached through the tunnel, and what it does with the
/// traffic is unknown.
pub fn is_local_proxy(proxy_url: &str) -> bool {
    url::Url::parse(proxy_url).is_ok_and(|u| match u.host() {
        Some(url::Host::Domain(d)) => d == "localhost",
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_is_not_a_vpn_but_can_be_listed() {
        assert!(!is_tunnel("lo"));
        assert!(interface_addresses().iter().any(|(n, _)| n == "lo"));
        assert_eq!(
            active_vpn(Some("lo")).unwrap().address,
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
        assert_eq!(active_vpn(Some("does-not-exist")), None);
    }

    #[test]
    fn local_proxies() {
        assert!(is_local_proxy("http://127.0.0.1:8080"));
        assert!(is_local_proxy("socks5://localhost:9050"));
        assert!(is_local_proxy("http://[::1]:3128"));
        assert!(!is_local_proxy("http://10.0.0.2:8080"));
    }
}
