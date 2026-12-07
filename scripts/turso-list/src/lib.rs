//! The thread list while mail is still arriving.
//!
//! Turso 0.8 is a local engine with concurrent writes, but it does not run
//! FTS5, the mailbox's SQL functions, or SQLite's backup API. This compares
//! the list itself. The mailbox stays on SQLite while that engine is ahead.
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

    const THREADS: i64 = 4_000;
    const PER_THREAD: i64 = 3;
    const EXTRA: i64 = 800;
    const PAGES: usize = 40;

    const SCHEMA: &str = "
CREATE TABLE threads (
  id INTEGER PRIMARY KEY,
  account_id INTEGER NOT NULL,
  last_message_at INTEGER NOT NULL,
  snippet TEXT NOT NULL
);
CREATE INDEX idx_threads_recent ON threads(account_id, last_message_at DESC, id DESC);
CREATE TABLE messages (
  id INTEGER PRIMARY KEY,
  thread_id INTEGER NOT NULL,
  subject TEXT NOT NULL,
  date INTEGER NOT NULL
);
CREATE INDEX idx_messages_thread ON messages(thread_id, date DESC);
";

    const LIST: &str = "
SELECT t.id, t.snippet,
       (SELECT m.subject FROM messages m
        WHERE m.thread_id = t.id ORDER BY m.date DESC LIMIT 1) AS subject
FROM threads t
WHERE t.account_id = 1
ORDER BY t.last_message_at DESC, t.id DESC
LIMIT 50
";

    #[derive(Debug)]
    struct Times {
        seed: Duration,
        list: Duration,
        concurrent: Duration,
    }

    fn sqlite_times(path: &Path) -> Times {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let seed = Instant::now();
        seed_sqlite(&conn, 1, THREADS, PER_THREAD);
        let seed = seed.elapsed();
        let list = Instant::now();
        let mut list_stmt = conn.prepare(LIST).unwrap();
        for _ in 0..PAGES {
            let count: i64 = list_stmt
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .count()
                .try_into()
                .unwrap();
            assert_eq!(count, 50);
        }
        drop(list_stmt);
        let list = list.elapsed();
        let reader = rusqlite::Connection::open(path).unwrap();
        reader.pragma_update(None, "query_only", "ON").unwrap();
        let concurrent = Instant::now();
        let writer =
            std::thread::spawn(move || seed_sqlite(&conn, THREADS * PER_THREAD + 1, EXTRA, 1));
        let reading = std::thread::spawn(move || {
            for _ in 0..PAGES {
                let _ = reader
                    .prepare(LIST)
                    .unwrap()
                    .query_map([], |row| row.get::<_, i64>(0))
                    .unwrap()
                    .count();
            }
        });
        writer.join().unwrap();
        reading.join().unwrap();
        Times {
            seed,
            list,
            concurrent: concurrent.elapsed(),
        }
    }

    fn seed_sqlite(conn: &rusqlite::Connection, first_message: i64, threads: i64, per_thread: i64) {
        let tx = conn.unchecked_transaction().unwrap();
        let mut insert_thread = tx
        .prepare(
            "INSERT INTO threads (id, account_id, last_message_at, snippet) VALUES (?1, 1, ?2, ?3)",
        )
        .unwrap();
        let mut insert_message = tx
            .prepare("INSERT INTO messages (id, thread_id, subject, date) VALUES (?1, ?2, ?3, ?4)")
            .unwrap();
        let start_thread = if first_message == 1 {
            1
        } else {
            (first_message - 1) / per_thread + 1
        };
        for thread in start_thread..start_thread + threads {
            insert_thread
                .execute(rusqlite::params![thread, thread, format!("note {thread}")])
                .unwrap();
            for n in 0..per_thread {
                let id = if first_message == 1 {
                    (thread - 1) * per_thread + n + 1
                } else {
                    first_message + (thread - start_thread) * per_thread + n
                };
                insert_message
                    .execute(rusqlite::params![
                        id,
                        thread,
                        format!("Subject {thread}"),
                        thread * 10 + n
                    ])
                    .unwrap();
            }
        }
        drop(insert_thread);
        drop(insert_message);
        tx.commit().unwrap();
    }

    async fn turso_times(path: &Path) -> Times {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        // Local file only. No cloud URL, no sync token, and encryption stays off:
        // it would add overhead on an engine that is already behind SQLite here.
        let database = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        #[cfg(unix)]
        if path.is_file() {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let mut conn = database.connect().unwrap();
        conn.execute_batch(SCHEMA).await.unwrap();
        let seed = Instant::now();
        seed_turso(&mut conn, 1, THREADS, PER_THREAD).await;
        let seed = seed.elapsed();
        let list = Instant::now();
        let mut list_stmt = conn.prepare(LIST).await.unwrap();
        for _ in 0..PAGES {
            let mut rows = list_stmt.query(()).await.unwrap();
            let mut count = 0;
            while rows.next().await.unwrap().is_some() {
                count += 1;
            }
            assert_eq!(count, 50);
        }
        drop(list_stmt);
        let list = list.elapsed();
        let reader = database.connect().unwrap();
        let concurrent = Instant::now();
        let write = seed_turso(&mut conn, THREADS * PER_THREAD + 1, EXTRA, 1);
        let read = async {
            for _ in 0..PAGES {
                let mut rows = reader.query(LIST, ()).await.unwrap();
                while rows.next().await.unwrap().is_some() {}
            }
        };
        tokio::join!(write, read);
        Times {
            seed,
            list,
            concurrent: concurrent.elapsed(),
        }
    }

    async fn seed_turso(
        conn: &mut turso::Connection,
        first_message: i64,
        threads: i64,
        per_thread: i64,
    ) {
        let tx = conn.transaction().await.unwrap();
        let mut insert_thread = tx
        .prepare(
            "INSERT INTO threads (id, account_id, last_message_at, snippet) VALUES (?1, 1, ?2, ?3)",
        )
        .await
        .unwrap();
        let mut insert_message = tx
            .prepare("INSERT INTO messages (id, thread_id, subject, date) VALUES (?1, ?2, ?3, ?4)")
            .await
            .unwrap();
        let start_thread = if first_message == 1 {
            1
        } else {
            (first_message - 1) / per_thread + 1
        };
        for thread in start_thread..start_thread + threads {
            insert_thread
                .execute((thread, thread, format!("note {thread}")))
                .await
                .unwrap();
            for n in 0..per_thread {
                let id = if first_message == 1 {
                    (thread - 1) * per_thread + n + 1
                } else {
                    first_message + (thread - start_thread) * per_thread + n
                };
                insert_message
                    .execute((id, thread, format!("Subject {thread}"), thread * 10 + n))
                    .await
                    .unwrap();
            }
        }
        drop(insert_thread);
        drop(insert_message);
        tx.commit().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_list_stays_ahead_while_mail_arrives() {
        let root = tempfile::tempdir().unwrap();
        let sqlite = sqlite_times(&root.path().join("sqlite.db"));
        let turso = turso_times(&root.path().join("turso.db")).await;
        eprintln!(
            "list bench seed sqlite {:?} turso {:?} | quiet list sqlite {:?} turso {:?} | while writing sqlite {:?} turso {:?}",
            sqlite.seed, turso.seed, sqlite.list, turso.list, sqlite.concurrent, turso.concurrent
        );
        let mode = std::fs::metadata(root.path().join("turso.db"))
            .unwrap()
            .permissions();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(mode.mode() & 0o077, 0);
        }
        let _ = mode;
        assert!(
            sqlite.seed < turso.seed
                && sqlite.list < turso.list
                && sqlite.concurrent < turso.concurrent,
            "expected SQLite to stay ahead of Turso 0.8 on this list, sqlite {sqlite:?} turso {turso:?}"
        );
    }
}
