use std::process::{Command, Output};

use testkit::Database;

const MIGRATIONS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../contracts/db/migrations"
);

fn run(url: &str, path: &str, arguments: &[&str], options: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_migrate"))
        .args([&["-path", path], arguments].concat())
        .env("DATABASE_URL", url)
        .env("PGOPTIONS", options)
        .output()
        .unwrap()
}

fn text(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

fn succeed(url: &str, arguments: &[&str]) -> String {
    let output = run(url, MIGRATIONS, arguments, "");
    assert!(output.status.success(), "{}", text(&output));
    text(&output)
}

fn upstream(database: &Database, arguments: &[&str]) -> String {
    let mount = format!("{MIGRATIONS}:/migrations:ro");
    let network = format!("container:{}", database.container.id);
    let command = [
        "run",
        "--rm",
        "--network",
        &network,
        "-v",
        &mount,
        "migrate/migrate:v4.20.1",
        "-path",
        "/migrations",
        "-database",
        "postgres://postgres:test@127.0.0.1:5432/postgres?sslmode=disable",
    ];
    let output = Command::new("docker")
        .args([&command[..], arguments].concat())
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    text(&output)
}

async fn state(database: &Database) -> (Option<(i64, bool)>, i64) {
    let client = database.pool.get().await.unwrap();
    let sql = "SELECT version, dirty FROM public.schema_migrations";
    let version = client.query_opt(sql, &[]).await.unwrap();
    let sql = "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'jammy'";
    let tables = client.query_one(sql, &[]).await.unwrap().get(0);
    (version.map(|row| (row.get(0), row.get(1))), tables)
}

#[tokio::test]
async fn interoperates_with_golang_migrate() {
    let database = Database::empty().await;
    let url = &database.url;
    let latest = std::fs::read_dir(MIGRATIONS).unwrap().count() as i64 / 2;
    assert!(succeed(url, &["up"]).contains("1/u init"));
    let (version, tables) = state(&database).await;
    assert_eq!(version, Some((latest, false)));
    assert!(upstream(&database, &["up"]).contains("no change"));
    assert_eq!(succeed(url, &["up"]), "no change\n");
    assert_eq!(succeed(url, &["version"]), format!("{latest}\n"));
    upstream(&database, &["down", "2"]);
    assert_eq!(succeed(url, &["version"]), format!("{}\n", latest - 2));
    succeed(url, &["up", "1"]);
    succeed(url, &["goto", "2"]);
    assert_eq!(upstream(&database, &["version"]), "2\n");
    succeed(url, &["down", "-all"]);
    assert_eq!(state(&database).await, (None, 0));
    let missing = run(url, MIGRATIONS, &["version"], "");
    assert_eq!(text(&missing), "error: no migration\n");
    upstream(&database, &["up"]);
    assert_eq!(succeed(url, &["up"]), "no change\n");
    assert_eq!(state(&database).await, (Some((latest, false)), tables));
}

#[tokio::test]
async fn failed_migration_stays_dirty_until_forced() {
    let database = Database::empty().await;
    let directory = tempfile::tempdir().unwrap();
    let write = |name: &str, sql: &str| {
        std::fs::write(directory.path().join(name), sql).unwrap();
    };
    write("0001_one.up.sql", "CREATE TABLE one (id int);");
    write(
        "0002_two.up.sql",
        "CREATE TABLE two (id int);\nSELECT 1;\nSELECT nothing;\n",
    );
    let path = directory.path().to_str().unwrap();
    let up = || run(&database.url, path, &["up"], "");
    let failed = up();
    assert_eq!(failed.status.code(), Some(1));
    let message = text(&failed);
    assert!(message.contains("1/u one"), "{message}");
    assert!(message.contains("in 0002_two.up.sql line 3"), "{message}");
    let client = database.pool.get().await.unwrap();
    let sql = "SELECT to_regclass('one') IS NOT NULL, to_regclass('two') IS NULL";
    let row = client.query_one(sql, &[]).await.unwrap();
    assert!(row.get::<_, bool>(0) && row.get::<_, bool>(1));
    assert!(text(&up()).contains("Dirty database version 2."));
    write("0002_two.up.sql", "CREATE TABLE two (id int);");
    let forced = run(&database.url, path, &["force", "1"], "");
    assert!(forced.status.success(), "{}", text(&forced));
    assert!(up().status.success());
    let unknown = run(&database.url, path, &["goto", "9"], "");
    assert!(text(&unknown).contains("no migration found for version 9"));
}

#[tokio::test]
async fn waits_for_the_lock_golang_migrate_takes() {
    let database = Database::empty().await;
    succeed(&database.url, &["up"]);
    let client = database.pool.get().await.unwrap();
    let hold = "SELECT pg_advisory_lock(3280485947)";
    client.batch_execute(hold).await.unwrap();
    let options = "-c lock_timeout=300 -c statement_timeout=10000";
    let blocked = run(&database.url, MIGRATIONS, &["up"], options);
    assert!(
        text(&blocked).contains("lock timeout"),
        "{}",
        text(&blocked)
    );
    client
        .batch_execute("SELECT pg_advisory_unlock_all()")
        .await
        .unwrap();
    assert_eq!(succeed(&database.url, &["up"]), "no change\n");
}

#[test]
fn rejects_bad_invocations() {
    let check = |arguments: &[&str], message: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_migrate"))
            .args(arguments)
            .env_remove("DATABASE_URL")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(text(&output).contains(message), "{}", text(&output));
    };
    check(&["-path", "/x", "up"], "DATABASE_URL is required");
    check(&["-path", "/x", "down"], "down needs N or -all");
    check(&["-path", "/x", "drop"], "usage:");
    check(&["force"], "please specify version V");
    check(&[], "usage:");
}
