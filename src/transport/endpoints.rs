//! Admin-supplied OpenAI-compatible endpoints. Resolve once per model adapter and
//! pin public addresses for the lifetime of this job. Never reuse across profiles.
use crate::error::{Error, Result, check};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

pub fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => {
            let [a, b, c, _] = v.octets();
            !(v.is_private()
                || v.is_loopback()
                || v.is_link_local()
                || v.is_documentation()
                || a == 0
                || a >= 224
                || matches!(
                    (a, b, c),
                    (100, 64..=127, _) | (192, 0, 0) | (192, 88, 99) | (198, 18..=19, _)
                )
                || v.octets() == [168, 63, 129, 16])
        }
        IpAddr::V6(v) => {
            let [a, b, ..] = v.segments();
            a & 0xe000 == 0x2000
                && !matches!(
                    (a, b),
                    (0x2001, 0..=0x1ff) | (0x2001, 0xdb8) | (0x2002, _) | (0x3fff, _)
                )
        }
    }
}
const INVALID: &str = "请填写公网 HTTPS 地址，不包含账号、密钥、查询参数或片段";
fn parse(raw: &str) -> Result<reqwest::Url> {
    check(
        raw.len() <= 1024
            && !raw.contains(['\\', '#', '?', '@'])
            && !raw.chars().any(char::is_whitespace),
        INVALID,
    )?;
    let url = reqwest::Url::parse(raw).map_err(|_| Error::bad(INVALID))?;
    check(
        url.scheme() == "https"
            && url.username().is_empty()
            && url.password().is_none()
            && url.port_or_known_default().is_some_and(|p| p > 0)
            && url.query().is_none()
            && url.fragment().is_none(),
        INVALID,
    )?;
    let host = url
        .host_str()
        .ok_or_else(|| Error::bad(INVALID))?
        .trim_matches(['[', ']']);
    check(
        if let Ok(ip) = host.parse() {
            public(ip)
        } else {
            host.len() <= 253
                && host.contains('.')
                && host.split('.').all(|p| {
                    !p.is_empty()
                        && p.len() <= 63
                        && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
                && ![".local", ".localhost", ".internal", ".home.arpa"]
                    .iter()
                    .any(|t| host.ends_with(t))
        },
        INVALID,
    )?;
    Ok(url)
}
/// Normalize an OpenAI-compatible endpoint. "custom" uses an exact base path
/// with standard HTTPS port and a DNS name. "compatible" also accepts a full
/// path and infers /v1 for a bare host. Built-in endpoints cannot be overridden.
pub fn normalize(provider: &str, raw: &str) -> Result<String> {
    if provider == "custom" {
        let url = parse(raw.trim_end_matches('/'))?;
        check(url.domain().is_some() && url.port().is_none(), INVALID)?;
        let endpoint = format!("{}/chat/completions", url.as_str().trim_end_matches('/'));
        parse(&endpoint)?;
        return Ok(endpoint);
    }
    if provider != "compatible" {
        check(raw.is_empty(), "内置服务商不能自定义地址")?;
        return Ok(String::new());
    }
    let url = parse(raw.trim())?;
    let path = url.path().trim_end_matches('/');
    let suffix = if path.is_empty() {
        "/v1/chat/completions"
    } else if path.ends_with("/chat/completions") {
        ""
    } else {
        "/chat/completions"
    };
    let endpoint = format!("{}{}", url.as_str().trim_end_matches('/'), suffix);
    parse(&endpoint)?;
    Ok(endpoint)
}
pub(crate) async fn client(endpoint: &str, strict: bool, batch: bool) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(if batch { 12 } else { 8 }))
        .redirect(reqwest::redirect::Policy::none())
        .https_only(true)
        .no_proxy();
    if !endpoint.is_empty() {
        let url = parse(endpoint)?;
        let host = url.host_str().unwrap().trim_matches(['[', ']']);
        let port = url.port_or_known_default().unwrap();
        let lookup_error = || Error::unavailable("自定义模型服务域名解析失败，请检查地址");
        let addresses: Vec<SocketAddr> = tokio::time::timeout(
            Duration::from_secs(if strict { 6 } else { 8 }),
            tokio::net::lookup_host((host, port)),
        )
        .await
        .map_err(|_| lookup_error())?
        .map_err(|_| lookup_error())?
        .collect();
        // Preserve the strict custom-endpoint policy: exclude the entire
        // 192.0.0.0/16 around special-use ranges, even public subnets. This
        // conservative DNS allow-list rule is independent of batch deadlines.
        if strict {
            check(
                addresses.iter().all(|a| {
                    public(a.ip()) && !matches!(a.ip(),IpAddr::V4(ip) if ip.octets()[0..2]==[192,0])
                }),
                INVALID,
            )?
        }
        let addresses: Vec<_> = addresses
            .into_iter()
            .filter(|a| public(a.ip()))
            .take(16)
            .collect();
        check(
            !addresses.is_empty(),
            "自定义模型仅允许可访问的公网 HTTPS 地址",
        )?;
        builder = builder.resolve_to_addrs(host, &addresses);
    }
    builder
        .build()
        .map_err(|_| Error::unavailable("模型连接初始化失败"))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn public_https_only() {
        for v in [
            "http://example.org/v1",
            "https://localhost",
            "https://127.0.0.1:9999",
            "https://[::1]",
            "https://model.local",
            "https://models.example.org/v1?token=placeholder",
            "https://10.1.1.8/v1",
            "https://[::ffff:127.0.0.1]",
        ] {
            assert!(normalize("compatible", v).is_err(), "{v}");
        }
        assert!(normalize("deepseek", "https://example.org").is_err());
        for base in [
            "https://api.example.org",
            "https://api.example.org/v1/",
            "https://api.example.org/v1/chat/completions",
        ] {
            assert_eq!(
                normalize("compatible", base).unwrap(),
                "https://api.example.org/v1/chat/completions"
            )
        }
        assert_eq!(
            normalize("compatible", "https://api.example.org:8443/proxy/openai/v2").unwrap(),
            "https://api.example.org:8443/proxy/openai/v2/chat/completions"
        )
    }
}
