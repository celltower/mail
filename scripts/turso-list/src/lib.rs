//! The thread list for 2 or 10 accounts and 2,000, 10,000, or 100,000 messages.
//!
//! Turso 0.8 is a local engine with concurrent writes, but it does not run
//! FTS5, the mailbox's SQL functions, or SQLite's backup API. This compares
//! the list itself. Both engines get the cache the app gives its mail
//! database (8 MiB, `synchronous=NORMAL`).
//!
//! Release runs on this shape: SQLite is ahead for importing, for the first
//! inbox page, and for a count. Turso is often ahead for the few milliseconds
//! where a list runs while a small batch of new mail is being written. That
//! overlap is printed and not asserted, because the two engines trade places
//! there.
//!
//! This package is not a workspace member. Run it with:
//!
//! ```text
//! cargo test --manifest-path scripts/turso-list/Cargo.toml --release -- --nocapture
//! ```

#[cfg(test)]
mod comparison {
    use std::path::Path;
    use std::time::{Duration, Instant};

    const PAGES: usize = 20;
    const CACHE_KIB: i64 = 8_192;

    const SCHEMA: &str = "
CREATE TABLE threads (
  id INTEGER PRIMARY KEY,
  account_id INTEGER NOT NULL,
  last_message_at INTEGER NOT NULL,
  snippet TEXT NOT NULL
);
CREATE INDEX idx_threads_recent ON threads(account_id, last_message_at DESC, id DESC);
CREATE INDEX idx_threads_last_msg ON threads(last_message_at DESC, id DESC);
CREATE TABLE messages (
  id INTEGER PRIMARY KEY,
  thread_id INTEGER NOT NULL,
  subject TEXT NOT NULL,
  date INTEGER NOT NULL
);
CREATE INDEX idx_messages_thread ON messages(thread_id, date DESC);
";

    const LIST_ONE: &str = "
SELECT t.id, t.snippet,
       (SELECT m.subject FROM messages m
        WHERE m.thread_id = t.id ORDER BY m.date DESC LIMIT 1) AS subject
FROM threads t
WHERE t.account_id = ?1
ORDER BY t.last_message_at DESC, t.id DESC
LIMIT 50
";

    const LIST_ALL: &str = "
SELECT t.id, t.snippet,
       (SELECT m.subject FROM messages m
        WHERE m.thread_id = t.id ORDER BY m.date DESC LIMIT 1) AS subject
FROM threads t
ORDER BY t.last_message_at DESC, t.id DESC
LIMIT 50
";

    const COUNT_ONE: &str = "SELECT COUNT(*) FROM threads WHERE account_id = ?1";

    #[derive(Clone, Copy)]
    struct Shape {
        accounts: i64,
        emails: i64,
    }

    #[derive(Clone, Copy)]
    struct Times {
        seed: Duration,
        one_account: Duration,
        all_accounts: Duration,
        count: Duration,
        concurrent: Duration,
    }

    fn tune_sqlite(conn: &rusqlite::Connection) {
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
        conn.pragma_update(None, "cache_size", -CACHE_KIB).unwrap();
        conn.pragma_update(None, "mmap_size", 8_388_608_i64)
            .unwrap();
        conn.pragma_update(None, "temp_store", "FILE").unwrap();
        conn.busy_timeout(Duration::from_secs(10)).unwrap();
    }

    fn sqlite_times(path: &Path, shape: Shape) -> Times {
        let conn = rusqlite::Connection::open(path).unwrap();
        tune_sqlite(&conn);
        conn.execute_batch(SCHEMA).unwrap();
        let seed = Instant::now();
        seed_sqlite(&conn, shape, 1);
        let seed = seed.elapsed();

        let mut one = conn.prepare(LIST_ONE).unwrap();
        let mut all = conn.prepare(LIST_ALL).unwrap();
        let mut count = conn.prepare(COUNT_ONE).unwrap();
        let _ = read_one(&mut one);
        let _ = read_all(&mut all);
        let _ = count.query_row([1], |row| row.get::<_, i64>(0)).unwrap();

        let one_account = Instant::now();
        for _ in 0..PAGES {
            assert_eq!(read_one(&mut one), 50);
        }
        let one_account = one_account.elapsed();
        let all_accounts = Instant::now();
        for _ in 0..PAGES {
            assert_eq!(read_all(&mut all), 50);
        }
        let all_accounts = all_accounts.elapsed();
        let count_time = Instant::now();
        for _ in 0..PAGES {
            let n: i64 = count.query_row([1], |row| row.get(0)).unwrap();
            assert!(n >= 50);
        }
        drop(one);
        drop(all);
        drop(count);
        let count_time = count_time.elapsed();

        let reader = rusqlite::Connection::open(path).unwrap();
        tune_sqlite(&reader);
        reader.pragma_update(None, "query_only", "ON").unwrap();
        let concurrent = Instant::now();
        let writer = std::thread::spawn(move || {
            seed_sqlite(
                &conn,
                Shape {
                    accounts: 1,
                    emails: 200,
                },
                shape.emails + 1,
            )
        });
        let reading = std::thread::spawn(move || {
            let mut stmt = reader.prepare(LIST_ONE).unwrap();
            for _ in 0..PAGES {
                assert_eq!(read_one(&mut stmt), 50);
            }
        });
        writer.join().unwrap();
        reading.join().unwrap();
        Times {
            seed,
            one_account,
            all_accounts,
            count: count_time,
            concurrent: concurrent.elapsed(),
        }
    }

    fn read_one(stmt: &mut rusqlite::Statement) -> i64 {
        stmt.query_map([1_i64], |row| row.get::<_, i64>(0))
            .unwrap()
            .count()
            .try_into()
            .unwrap()
    }

    fn read_all(stmt: &mut rusqlite::Statement) -> i64 {
        stmt.query_map([], |row| row.get::<_, i64>(0))
            .unwrap()
            .count()
            .try_into()
            .unwrap()
    }

    fn seed_sqlite(conn: &rusqlite::Connection, shape: Shape, first_id: i64) {
        let tx = conn.unchecked_transaction().unwrap();
        let mut insert_thread = tx
            .prepare(
                "INSERT INTO threads (id, account_id, last_message_at, snippet) VALUES (?1, ?2, ?3, ?4)",
            )
            .unwrap();
        let mut insert_message = tx
            .prepare("INSERT INTO messages (id, thread_id, subject, date) VALUES (?1, ?1, ?2, ?3)")
            .unwrap();
        for offset in 0..shape.emails {
            let id = first_id + offset;
            let account = if shape.accounts == 1 {
                1
            } else {
                (id - 1) % shape.accounts + 1
            };
            insert_thread
                .execute(rusqlite::params![id, account, id, format!("note {id}")])
                .unwrap();
            insert_message
                .execute(rusqlite::params![id, format!("Subject {id}"), id])
                .unwrap();
        }
        drop(insert_thread);
        drop(insert_message);
        tx.commit().unwrap();
    }

    async fn tune_turso(conn: &turso::Connection) {
        // Pragmas return a row, so they go through query. A mode Turso does
        // not implement is left at its default and reported.
        for sql in [
            "PRAGMA journal_mode=WAL",
            "PRAGMA synchronous=NORMAL",
            "PRAGMA cache_size=-8192",
        ] {
            match conn.query(sql, ()).await {
                Ok(mut rows) => while rows.next().await.unwrap().is_some() {},
                Err(error) => eprintln!("turso pragma left at default ({sql}): {error}"),
            }
        }
    }

    async fn open_turso(path: &Path) -> turso::Database {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        // Local file only. No cloud URL, no sync token, and encryption stays off.
        let database = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        #[cfg(unix)]
        if path.is_file() {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        database
    }

    async fn turso_times(path: &Path, shape: Shape) -> Times {
        let database = open_turso(path).await;
        let mut conn = database.connect().unwrap();
        tune_turso(&conn).await;
        conn.execute_batch(SCHEMA).await.unwrap();
        let seed = Instant::now();
        seed_turso(&mut conn, shape, 1).await;
        let seed = seed.elapsed();

        let mut one = conn.prepare(LIST_ONE).await.unwrap();
        let mut all = conn.prepare(LIST_ALL).await.unwrap();
        let mut count = conn.prepare(COUNT_ONE).await.unwrap();
        let _ = read_one_turso(&mut one).await;
        let _ = read_all_turso(&mut all).await;
        let _ = count_one_turso(&mut count).await;

        let one_account = Instant::now();
        for _ in 0..PAGES {
            assert_eq!(read_one_turso(&mut one).await, 50);
        }
        let one_account = one_account.elapsed();
        let all_accounts = Instant::now();
        for _ in 0..PAGES {
            assert_eq!(read_all_turso(&mut all).await, 50);
        }
        let all_accounts = all_accounts.elapsed();
        let count_time = Instant::now();
        for _ in 0..PAGES {
            assert!(count_one_turso(&mut count).await >= 50);
        }
        drop(one);
        drop(all);
        drop(count);
        let count_time = count_time.elapsed();

        let reader = database.connect().unwrap();
        tune_turso(&reader).await;
        let concurrent = Instant::now();
        let write = seed_turso(
            &mut conn,
            Shape {
                accounts: 1,
                emails: 200,
            },
            shape.emails + 1,
        );
        let read = async {
            let mut stmt = reader.prepare(LIST_ONE).await.unwrap();
            for _ in 0..PAGES {
                assert_eq!(read_one_turso(&mut stmt).await, 50);
            }
        };
        tokio::join!(write, read);
        Times {
            seed,
            one_account,
            all_accounts,
            count: count_time,
            concurrent: concurrent.elapsed(),
        }
    }

    async fn read_one_turso(stmt: &mut turso::Statement) -> i64 {
        let mut rows = stmt.query([1_i64]).await.unwrap();
        let mut count = 0;
        while rows.next().await.unwrap().is_some() {
            count += 1;
        }
        count
    }

    async fn read_all_turso(stmt: &mut turso::Statement) -> i64 {
        let mut rows = stmt.query(()).await.unwrap();
        let mut count = 0;
        while rows.next().await.unwrap().is_some() {
            count += 1;
        }
        count
    }

    async fn count_one_turso(stmt: &mut turso::Statement) -> i64 {
        let row = stmt.query_row([1_i64]).await.unwrap();
        row.get(0).unwrap()
    }

    async fn seed_turso(conn: &mut turso::Connection, shape: Shape, first_id: i64) {
        let tx = conn.transaction().await.unwrap();
        let mut insert_thread = tx
            .prepare(
                "INSERT INTO threads (id, account_id, last_message_at, snippet) VALUES (?1, ?2, ?3, ?4)",
            )
            .await
            .unwrap();
        let mut insert_message = tx
            .prepare("INSERT INTO messages (id, thread_id, subject, date) VALUES (?1, ?1, ?2, ?3)")
            .await
            .unwrap();
        for offset in 0..shape.emails {
            let id = first_id + offset;
            let account = if shape.accounts == 1 {
                1
            } else {
                (id - 1) % shape.accounts + 1
            };
            insert_thread
                .execute((id, account, id, format!("note {id}")))
                .await
                .unwrap();
            insert_message
                .execute((id, format!("Subject {id}"), id))
                .await
                .unwrap();
        }
        drop(insert_thread);
        drop(insert_message);
        tx.commit().await.unwrap();
    }

    fn ms(duration: Duration) -> f64 {
        duration.as_secs_f64() * 1_000.0
    }

    fn report(label: &str, shape: Shape, sqlite: Times, turso: Times) {
        eprintln!(
            "{label} accounts {} emails {} | seed sqlite {:.2}ms turso {:.2}ms | one account {:.3}ms / {:.3}ms | all accounts {:.3}ms / {:.3}ms | count {:.3}ms / {:.3}ms | while writing {:.2}ms / {:.2}ms",
            shape.accounts,
            shape.emails,
            ms(sqlite.seed),
            ms(turso.seed),
            ms(sqlite.one_account),
            ms(turso.one_account),
            ms(sqlite.all_accounts),
            ms(turso.all_accounts),
            ms(sqlite.count),
            ms(turso.count),
            ms(sqlite.concurrent),
            ms(turso.concurrent),
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn several_accounts_and_a_few_thousand_messages() {
        let shapes = [
            Shape {
                accounts: 2,
                emails: 2_000,
            },
            Shape {
                accounts: 2,
                emails: 10_000,
            },
            Shape {
                accounts: 10,
                emails: 2_000,
            },
            Shape {
                accounts: 10,
                emails: 10_000,
            },
            Shape {
                accounts: 10,
                emails: 100_000,
            },
        ];
        let root = tempfile::tempdir().unwrap();
        for (index, shape) in shapes.into_iter().enumerate() {
            let sqlite = sqlite_times(&root.path().join(format!("sqlite-{index}.db")), shape);
            let turso_path = root.path().join(format!("turso-{index}.db"));
            let turso = turso_times(&turso_path, shape).await;
            report(
                if shape.emails == 100_000 {
                    "10k each"
                } else {
                    "mailbox"
                },
                shape,
                sqlite,
                turso,
            );
            let mode = std::fs::metadata(&turso_path).unwrap().permissions();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(mode.mode() & 0o077, 0);
            }
            let _ = mode;
            assert!(
                sqlite.seed < turso.seed
                    && sqlite.one_account < turso.one_account
                    && sqlite.all_accounts < turso.all_accounts
                    && sqlite.count < turso.count,
                "import, inbox page, and count should stay ahead on SQLite at {} accounts and {} messages",
                shape.accounts,
                shape.emails
            );
        }
    }
}
