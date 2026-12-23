use axum::response::Response;
use serde_json::{Value, json};
use url::form_urlencoded;

use crate::app::json_response;

const MAX_DIGITS: usize = 4300;

fn unescape(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let escaped = |index: usize| {
        let digits = bytes.get(index + 1..index + 3);
        digits.is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
    };
    let valid = (0..bytes.len()).all(|index| bytes[index] != b'%' || escaped(index));
    let field = format!("={}", text.replace('=', "%3D"));
    valid.then(|| {
        form_urlencoded::parse(field.as_bytes())
            .next()
            .map(|(_, value)| value.into_owned())
            .unwrap_or_default()
    })
}

pub fn last(query: &str, name: &str) -> Option<String> {
    query
        .split('&')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (unescape(key)? == name).then(|| unescape(value).unwrap_or_else(|| value.to_owned()))
        })
        .next_back()
}

fn is_integer(text: &str) -> bool {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (digits, zeros) = digits.split_once('.').unwrap_or((digits, "0"));
    let grouped = digits
        .split('_')
        .all(|group| !group.is_empty() && group.bytes().all(|byte| byte.is_ascii_digit()));
    grouped && !zeros.is_empty() && zeros.bytes().all(|byte| byte == b'0')
}

fn check(input: &str, max: i32) -> Result<i32, Value> {
    let text = input.trim();
    if !is_integer(text) {
        return Err(json!({
            "type": "int_parsing",
            "msg": "Input should be a valid integer, unable to parse string as an integer",
        }));
    }
    let digits = text.split('.').next().unwrap_or_default();
    if digits.len() > MAX_DIGITS {
        return Err(json!({
            "type": "int_parsing_size",
            "msg": "Unable to parse input string as an integer, exceeded maximum size",
        }));
    }
    let magnitude = digits
        .trim_start_matches(['+', '-', '0', '_'])
        .replace('_', "");
    if digits.starts_with('-') || magnitude.is_empty() {
        return Err(json!({
            "type": "greater_than_equal",
            "msg": "Input should be greater than or equal to 1",
            "ctx": {"ge": 1},
        }));
    }
    match magnitude.parse() {
        Ok(number) if number <= max => Ok(number),
        _ => Err(json!({
            "type": "less_than_equal",
            "msg": format!("Input should be less than or equal to {max}"),
            "ctx": {"le": max},
        })),
    }
}

pub fn integer(query: &str, name: &str, fallback: i32, max: i32) -> Result<i32, Box<Response>> {
    let Some(input) = last(query, name) else {
        return Ok(fallback);
    };
    check(&input, max).map_err(|mut issue| {
        issue["loc"] = json!(["query", name]);
        issue["input"] = json!(input);
        Box::new(json_response(
            422,
            "application/problem+json",
            &json!({
                "type": "https://jammy.dev/problems/validation_error",
                "title": "Request validation failed",
                "status": 422,
                "detail": [issue],
            }),
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_the_last_value() {
        let query = "limit=1&x=%zz&li%6Dit=a+b%2Bc=d&%zz=3";
        assert_eq!(last(query, "limit").unwrap(), "a b+c=d");
        assert_eq!(last(query, "x").unwrap(), "%zz");
        assert_eq!(last("limit", "limit").unwrap(), "");
        assert_eq!(last("limit=%ff", "limit").unwrap(), "\u{fffd}");
        assert_eq!(last("", "limit"), None);
    }

    #[test]
    fn checks_integers_like_python() {
        for (input, want) in [("1", 1), (" +2_0_0 ", 200), ("007.00", 7)] {
            assert_eq!(check(input, 200), Ok(want), "{input}");
        }
        let long = "1".repeat(4301);
        let big = "9".repeat(4300);
        for (input, kind) in [
            ("", "int_parsing"),
            ("1__0", "int_parsing"),
            ("_1", "int_parsing"),
            ("1.5", "int_parsing"),
            ("1.", "int_parsing"),
            ("1e1", "int_parsing"),
            ("0", "greater_than_equal"),
            ("-5", "greater_than_equal"),
            ("201", "less_than_equal"),
            (&big, "less_than_equal"),
            (&long, "int_parsing_size"),
        ] {
            assert_eq!(check(input, 200).unwrap_err()["type"], kind, "{input}");
        }
    }
}
