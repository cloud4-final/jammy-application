use std::collections::HashMap;

use anyhow::{Result, bail};

pub fn parse(
    arguments: impl IntoIterator<Item = String>,
    known: &[&str],
) -> Result<(HashMap<String, String>, Vec<String>)> {
    let mut arguments = arguments.into_iter().peekable();
    let mut flags = HashMap::new();
    while let Some(argument) = arguments.next_if(|next| next.len() > 1 && next.starts_with('-')) {
        if argument == "--" {
            break;
        }
        let text = argument.strip_prefix("--").unwrap_or(&argument[1..]);
        let (name, value) = match text.split_once('=') {
            Some((name, value)) => (name, Some(value.to_owned())),
            None => (text, None),
        };
        if !known.contains(&name) {
            bail!("flag provided but not defined: -{name}");
        }
        let Some(value) = value.or_else(|| arguments.next()) else {
            bail!("flag needs an argument: -{name}");
        };
        flags.insert(name.to_owned(), value);
    }
    Ok((flags, arguments.collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(line: &str) -> Result<(HashMap<String, String>, Vec<String>)> {
        parse(line.split(' ').map(str::to_owned), &["path", "source"])
    }

    #[test]
    fn follows_go_flag_syntax() {
        let (flags, rest) = split("-path /a --source=b=c up -1").unwrap();
        assert_eq!((&*flags["path"], &*flags["source"]), ("/a", "b=c"));
        assert_eq!(rest, ["up", "-1"]);
        assert_eq!(split("-- -path").unwrap().1, ["-path"]);
        assert!(split("-other x").is_err() && split("-path").is_err());
    }
}
