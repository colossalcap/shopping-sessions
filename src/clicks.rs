//! Ad clicks: parsing and grouping by person.

use std::io;
use std::path::Path;

use crate::Config;
use crate::catalog::{Campaigns, Window};
use crate::events::PendingUsers;
use crate::input::ChunkedCsv;
use crate::intern::HexUser;
use crate::key::Key;
use crate::links::Links;
use crate::parallel::{Sharded, empty_shards, run_workers};
use crate::sessions::{self, Click};
use crate::timestamp;

const ROW_BYTES: usize = 42;

#[derive(Clone, Copy)]
pub struct PersonClick {
    pub person: Key,
    pub click: Click,
}

/// Reads all valid clicks and scatters them to person shards.
pub fn load(
    dir: &Path,
    config: &Config,
    window: &Window,
    campaigns: &Campaigns,
    links: &Links,
) -> io::Result<Sharded<PersonClick>> {
    let csv = ChunkedCsv::open(dir, config.chunk_bytes)?;
    let capacity = (csv.total_bytes() / ROW_BYTES / config.threads / sessions::SHARDS).max(32);
    Ok(Sharded::new(run_workers(config.threads, |_| {
        let mut out = empty_shards(sessions::SHARDS, capacity);
        let mut clicks: Vec<PersonClick> = Vec::with_capacity(8192);
        let mut pending = PendingUsers::default();
        let mut people = links.resolver();
        let mut times = timestamp::Parser::new();
        let mut buf = Vec::new();

        while csv.next_chunk(&mut buf, |[id, user, campaign, ts]| {
            if !id.is_empty()
                && !user.is_empty()
                && let Some(campaign) = campaigns.find(campaign)
                && let Some(ts) = times.parse(ts)
                && let Some(time) = window.encode_click(ts)
            {
                let id = Key::from_bytes_unordered(id);
                let click = Click { time, campaign: campaign as u32, id };
                if let Some(user) = HexUser::parse(user) {
                    let index = clicks.len() as u32;
                    clicks.push(PersonClick { person: Key::EMPTY, click });
                    pending.push(index, user, |i, key| clicks[i].person = key);
                } else {
                    clicks.push(PersonClick { person: Key::from_bytes(user), click });
                }
            }
        }) {
            pending.finish(|i, key| clicks[i].person = key);
            for (i, &PersonClick { person: user, click }) in clicks.iter().enumerate() {
                people.prefetch(|ahead| clicks.get(i + ahead).map(|c| c.person));
                let person = people.resolve(user);
                out[sessions::shard_of(person)].push(PersonClick { person, click });
            }
            clicks.clear();
        }
        out
    })))
}
