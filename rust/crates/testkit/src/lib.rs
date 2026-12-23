use std::path::Path;
use std::process::Command;
use std::time::Duration;

use deadpool_postgres::Pool;
use jammy_common::dbx;

pub struct Container {
    id: String,
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.id])
            .output();
    }
}

pub fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "docker {args:?}: {error}");
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

impl Container {
    pub fn run(args: &[&str]) -> Self {
        Self {
            id: docker(&[&["run", "-d"], args].concat()),
        }
    }

    pub fn address(&self, port: &str) -> String {
        docker(&["port", &self.id, &format!("{port}/tcp")])
    }

    pub fn exec(&self, args: &[&str]) -> String {
        docker(&[&["exec", "-u", "postgres", &self.id], args].concat())
    }

    pub fn stop(&self) {
        docker(&["stop", "-t", "1", &self.id]);
    }
}

pub async fn eventually<F: AsyncFnMut() -> bool>(what: &str, mut check: F) {
    for _ in 0..900 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out: {what}");
}

pub async fn migrate(pool: &Pool) {
    let client = pool.get().await.unwrap();
    let directory = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../contracts/db/migrations"
    );
    let mut files: Vec<_> = std::fs::read_dir(Path::new(directory))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_str().unwrap().ends_with(".up.sql"))
        .collect();
    files.sort();
    for file in files {
        let sql = std::fs::read_to_string(file).unwrap();
        client.batch_execute(&sql).await.unwrap();
    }
}

pub struct Database {
    pub url: String,
    pub pool: Pool,
    _container: Container,
}

impl Database {
    pub async fn empty() -> Self {
        let container = Container::run(&[
            "-p",
            "127.0.0.1::5432",
            "-e",
            "POSTGRES_PASSWORD=test",
            "--tmpfs",
            "/var/lib/postgresql/data",
            "postgres:17.12-trixie",
        ]);
        let address = container.address("5432");
        let url = format!("postgres://postgres:test@{address}/postgres?sslmode=disable");
        let pool = dbx::Settings::parse(&url, 16).unwrap().open().unwrap();
        eventually("postgres", async || {
            dbx::ping(&pool, Duration::from_secs(1)).await
        })
        .await;
        Self {
            url,
            pool,
            _container: container,
        }
    }

    pub async fn migrated() -> Self {
        let database = Self::empty().await;
        migrate(&database.pool).await;
        database
    }

    pub async fn execute(&self, sql: &str) {
        let client = self.pool.get().await.unwrap();
        client.batch_execute(sql).await.unwrap();
    }
}
