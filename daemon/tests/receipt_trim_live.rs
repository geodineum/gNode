//! The receipt stream's trim reads STORE's groups from a real ValKey: what STORE has written goes at three days,
//! what it lacks stays, and an observer's group does not count.
//!
//!   valkey-server --port 6394 --save "" --bind 127.0.0.1 --daemonize yes
//!   GNODE_TEST_VALKEY_URL=redis://127.0.0.1:6394 cargo test --test receipt_trim_live -- --ignored --test-threads=1

use gnode::integration::receipt::{store_mark_sync, trim_cutoff};

const DAY: u64 = 86_400_000;
const KEY: &str = "{s}:gnode:receipts:production";

fn conn() -> Option<redis::Connection> {
    let url = std::env::var("GNODE_TEST_VALKEY_URL").ok()?;
    let mut c = redis::Client::open(url).unwrap().get_connection().unwrap();
    let _: String = redis::cmd("FLUSHALL").query(&mut c).unwrap();
    Some(c)
}

fn now() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 }

fn ids(c: &mut redis::Connection) -> Vec<String> {
    let rows: Vec<(String, Vec<(String, String)>)> = redis::cmd("XRANGE").arg(KEY).arg("-").arg("+").query(c).unwrap();
    rows.into_iter().map(|(id, _)| id).collect()
}

fn trim(c: &mut redis::Connection, now: u64) {
    let (ms, seq) = trim_cutoff(now, store_mark_sync(c, KEY).expect("the groups can be read"));
    let _: i64 = redis::cmd("XTRIM").arg(KEY).arg("MINID").arg(format!("{ms}-{seq}")).query(c).unwrap();
}

fn read(c: &mut redis::Connection, group: &str, n: usize) -> Vec<String> {
    let r: redis::streams::StreamReadReply = redis::cmd("XREADGROUP").arg("GROUP").arg(group).arg("c1").arg("COUNT").arg(n)
        .arg("STREAMS").arg(KEY).arg(">").query(c).unwrap();
    r.keys.into_iter().flat_map(|k| k.ids.into_iter().map(|i| i.id)).collect()
}

#[test]
#[ignore]
fn store_written_receipts_leave_at_three_days_and_the_rest_stay() {
    let Some(mut c) = conn() else { return };
    let t = now();
    let at: Vec<String> = [10 * DAY, 5 * DAY, 2 * DAY, 3_600_000].iter().map(|a| format!("{}-0", t - a)).collect();
    for id in &at { let _: String = redis::cmd("XADD").arg(KEY).arg(id).arg("a").arg("1").query(&mut c).unwrap(); }

    assert_eq!(store_mark_sync(&mut c, KEY), Some(None), "no group is known as no group");
    trim(&mut c, t);
    assert_eq!(ids(&mut c), at, "no STORE group: nothing under 30 days goes");

    let _: String = redis::cmd("XGROUP").arg("CREATE").arg(KEY).arg("watch").arg("0").query(&mut c).unwrap();
    let _: String = redis::cmd("XGROUP").arg("CREATE").arg(KEY).arg("geodineum-store:pg").arg("0").query(&mut c).unwrap();
    trim(&mut c, t);
    assert_eq!(ids(&mut c), at, "a STORE group that has read nothing holds everything");

    let first = read(&mut c, "geodineum-store:pg", 1);
    trim(&mut c, t);
    assert_eq!(ids(&mut c), at, "read but not acknowledged is not written");

    let _: i64 = redis::cmd("XACK").arg(KEY).arg("geodineum-store:pg").arg(&first).query(&mut c).unwrap();
    let more = read(&mut c, "geodineum-store:pg", 2);
    let _: i64 = redis::cmd("XACK").arg(KEY).arg("geodineum-store:pg").arg(&more[0]).query(&mut c).unwrap();
    trim(&mut c, t);
    assert_eq!(ids(&mut c), at[2..].to_vec(), "written and older than three days goes; the pending one stays");

    let _: String = redis::cmd("XGROUP").arg("CREATE").arg(KEY).arg("geodineum-store:sq").arg("0").query(&mut c).unwrap();
    let _: String = redis::cmd("XADD").arg(KEY).arg("*").arg("a").arg("2").query(&mut c).unwrap();
    trim(&mut c, t);
    assert_eq!(ids(&mut c).len(), 3, "a second STORE adapter that has written nothing holds the rest");
}
