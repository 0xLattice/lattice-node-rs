use lattice_node::{
    core::progress::SyncStatus,
    runtime::metrics::{Chain, Sample, render},
};
fn main() {
    let sync = |blocked_on, tip_advanced_at, latched, jobs_queued| SyncStatus {
        blocked_on,
        tip_advanced_at,
        headers_synced: latched,
        synced: latched,
        jobs_queued,
        ..Default::default()
    };
    let (behind, waiting) = (
        sync("bodies", Some(100.5), true, 2),
        sync("parent", None, false, 0),
    );
    let chain = |path, validated_height, weighed_height, sync| Chain {
        path,
        validated_height,
        weighed_height,
        sync,
    };
    let odd = "Nexus/quote\"slash\\line\r\n";
    let cases = [
        (
            vec![chain("Nexus", Some(12), Some(15), &behind)],
            3,
            7,
            123.5,
        ),
        (vec![chain("Nexus", None, None, &waiting)], 0, 0, 456.25),
        (
            vec![
                chain("Nexus", Some(12), Some(15), &behind),
                chain(odd, Some(u64::MAX), None, &waiting),
            ],
            2,
            4,
            789.125,
        ),
    ];
    let values = cases.map(
        |(chains, peers, mempool_transactions, process_start_time)| {
            render(&Sample {
                chains,
                peers,
                mempool_transactions,
                process_start_time,
            })
        },
    );
    println!("{}", serde_json::to_string(&values).unwrap());
}
