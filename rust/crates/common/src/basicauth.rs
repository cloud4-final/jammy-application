use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http::{HeaderMap, header};

pub fn credentials(headers: &HeaderMap) -> Option<(String, Vec<u8>)> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let mut name = STANDARD.decode(token).ok()?;
    let colon = name.iter().position(|byte| *byte == b':')?;
    let password = name.split_off(colon + 1);
    name.truncate(colon);
    Some((String::from_utf8(name).ok()?, password))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_basic_credentials() {
        let parse = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::AUTHORIZATION, value.parse().unwrap());
            credentials(&headers)
        };
        let token = STANDARD.encode("user:pa:ss");
        let want = Some(("user".to_owned(), b"pa:ss".to_vec()));
        assert_eq!(parse(&format!("Basic {token}")), want);
        assert_eq!(parse(&format!("bAsIc {token}")), want);
        for bad in [
            format!("Bearer {token}"),
            format!("Basic  {token}"),
            "Basic".into(),
            "Basic !!".into(),
            format!("Basic {}", STANDARD.encode("user")),
            format!("Basic {}", STANDARD.encode(b"\xff:p")),
        ] {
            assert_eq!(parse(&bad), None, "{bad}");
        }
        assert_eq!(credentials(&HeaderMap::new()), None);
    }
}
