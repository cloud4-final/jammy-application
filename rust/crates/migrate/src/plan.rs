use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, ensure};

#[derive(Default)]
pub struct Migration {
    name: String,
    up: Option<PathBuf>,
    down: Option<PathBuf>,
}

pub type Migrations = BTreeMap<i64, Migration>;

#[derive(Debug, Eq, PartialEq)]
pub struct Step {
    pub label: String,
    pub target: Option<i64>,
    pub file: Option<PathBuf>,
}

#[derive(Clone, Copy)]
pub enum Command {
    Up(Option<usize>),
    Down(Option<usize>),
    Goto(i64),
}

fn parse(name: &str) -> Option<(i64, &str, bool)> {
    let (version, rest) = name.split_once('_')?;
    let up = rest.rsplit_once(".up.").map(|(name, _)| (name, true));
    let down = || rest.rsplit_once(".down.").map(|(name, _)| (name, false));
    let (name, up) = up.or_else(down)?;
    Some((version.parse().ok()?, name, up))
}

pub fn read(directory: &Path) -> Result<Migrations> {
    let entries = std::fs::read_dir(directory)
        .with_context(|| format!("open migrations {}", directory.display()))?;
    let mut migrations = Migrations::new();
    for entry in entries {
        let path = entry?.path();
        let file = path.file_name().unwrap_or_default().to_string_lossy();
        let Some((version, name, up)) = parse(&file) else {
            continue;
        };
        let migration = migrations.entry(version).or_default();
        name.clone_into(&mut migration.name);
        let slot = if up {
            &mut migration.up
        } else {
            &mut migration.down
        };
        let repeated = slot.replace(path.clone()).is_some();
        ensure!(!repeated, "duplicate migration file: {file}");
    }
    ensure!(
        !migrations.is_empty(),
        "no migrations in {}",
        directory.display()
    );
    Ok(migrations)
}

pub fn steps(migrations: &Migrations, current: Option<i64>, command: Command) -> Result<Vec<Step>> {
    let known = |version: i64| {
        let found = migrations.contains_key(&version);
        ensure!(found, "no migration found for version {version}");
        Ok(())
    };
    current.map_or(Ok(()), known)?;
    let after = |version: &i64| current.is_none_or(|current| *version > current);
    let up = migrations.iter().filter(|(version, _)| after(version));
    let up = up.map(|(version, migration)| Step {
        label: format!("{version}/u {}", migration.name),
        target: Some(*version),
        file: migration.up.clone(),
    });
    let applied: Vec<_> = migrations
        .iter()
        .filter(|(version, _)| !after(version))
        .collect();
    let down = applied.iter().enumerate().rev().map(|(index, entry)| Step {
        label: format!("{}/d {}", entry.0, entry.1.name),
        target: index.checked_sub(1).map(|previous| *applied[previous].0),
        file: entry.1.down.clone(),
    });
    let limited = |steps: Vec<Step>, limit: Option<usize>| match limit {
        Some(limit) if steps.len() < limit => {
            Err(anyhow!("limit {limit} short by {}", limit - steps.len()))
        }
        Some(limit) => Ok(steps.into_iter().take(limit).collect()),
        None => Ok(steps),
    };
    match command {
        Command::Up(limit) => limited(up.collect(), limit),
        Command::Down(limit) => limited(down.collect(), limit),
        Command::Goto(target) => {
            known(target)?;
            Ok(if after(&target) {
                up.take_while(|step| step.target <= Some(target)).collect()
            } else {
                down.take_while(|step| step.target >= Some(target))
                    .collect()
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn migrations() -> Migrations {
        let entry = |version: i64| {
            let migration = Migration {
                name: format!("m{version}"),
                up: Some(format!("{version}.up").into()),
                down: None,
            };
            (version, migration)
        };
        [1, 2, 5].into_iter().map(entry).collect()
    }

    fn labels(current: Option<i64>, command: Command) -> Result<Vec<String>> {
        let steps = steps(&migrations(), current, command)?;
        let label = |step: Step| format!("{} -> {:?}", step.label, step.target.unwrap_or(-1));
        Ok(steps.into_iter().map(label).collect())
    }

    #[test]
    fn plans_steps_like_golang_migrate() {
        let all = ["1/u m1 -> 1", "2/u m2 -> 2", "5/u m5 -> 5"];
        let back = ["5/d m5 -> 2", "2/d m2 -> 1", "1/d m1 -> -1"];
        assert_eq!(labels(None, Command::Up(None)).unwrap(), all);
        assert_eq!(labels(Some(1), Command::Up(Some(1))).unwrap(), all[1..2]);
        assert_eq!(labels(Some(5), Command::Down(None)).unwrap(), back);
        assert_eq!(labels(Some(5), Command::Down(Some(2))).unwrap(), back[..2]);
        assert_eq!(labels(None, Command::Goto(2)).unwrap(), all[..2]);
        assert_eq!(labels(Some(5), Command::Goto(1)).unwrap(), back[..2]);
        for (current, command) in [
            (Some(5), Command::Up(None)),
            (None, Command::Down(None)),
            (Some(2), Command::Goto(2)),
        ] {
            assert!(labels(current, command).unwrap().is_empty());
        }
        for (current, command) in [
            (Some(3), Command::Up(None)),
            (Some(1), Command::Goto(4)),
            (Some(2), Command::Up(Some(2))),
            (None, Command::Down(Some(1))),
        ] {
            assert!(labels(current, command).is_err());
        }
    }

    #[test]
    fn parses_file_names() {
        assert_eq!(parse("0002_a_b.up.sql"), Some((2, "a_b", true)));
        assert_eq!(parse("10_x.down.sql"), Some((10, "x", false)));
        assert!(parse("README.md").is_none() && parse("a_b.up.sql").is_none());
    }
}
