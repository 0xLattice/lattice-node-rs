use base64::{Engine, engine::general_purpose::STANDARD};
use lattice_cashew::Header;
use lattice_node::core::{mempool::*, mining::*, sync::PeerId};
use lattice_primitives::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
fn error(e: impl std::fmt::Debug) -> String {
    let s = format!("{e:?}");
    format!("{}{}", s[..1].to_lowercase(), &s[1..])
}
#[test]
fn actual_swift_mining_event_effect_trace() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/swift-mining.json")).unwrap();
    let input = &fixture["input"];
    let spec: ChainSpec = serde_json::from_value(input["spec"].clone()).unwrap();
    let transactions: Vec<_> = input["bodies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            Transaction::new(
                BTreeMap::new(),
                Header::new(serde_json::from_value::<TransactionBody>(v.clone()).unwrap()).unwrap(),
            )
        })
        .collect();
    let block: Block =
        lattice_cashew::cbor::decode(&STANDARD.decode(input["block"].as_str().unwrap()).unwrap())
            .unwrap();
    let mut state = MiningState::new(
        "A".into(),
        Some(spec),
        MiningConfig {
            max_pending_peer_admissions: 2,
            max_pending_per_peer: 1,
            max_pending_returned: 2,
            max_pending_submitted: 1,
            max_waiting_template_requests: 2,
            ..Default::default()
        },
    );
    let peer = PeerId {
        key: "peer".into(),
        session: 1,
    };
    let mut preflights: Vec<PreflightJob> = Vec::new();
    let mut builds: Vec<TemplateJob> = Vec::new();
    for (number, c) in input["commands"].as_array().unwrap().iter().enumerate() {
        let index = c["index"].as_u64().unwrap() as usize;
        let id = c["id"].as_u64().unwrap();
        let value = c["value"].as_str();
        let now = c["now"].as_i64().unwrap();
        let event = match c["op"].as_str().unwrap() {
            "receive" => Some(MiningEvent::TransactionReceived(
                transactions[index % transactions.len()].clone(),
                match value {
                    Some("local") => TransactionOrigin::Local(id),
                    Some("submitted") => TransactionOrigin::Submitted(id),
                    Some("restored") => TransactionOrigin::Restored(1000),
                    Some("returned") => TransactionOrigin::Returned,
                    _ => TransactionOrigin::Peer(peer.clone()),
                },
            )),
            "verdict" => preflights.iter().rev().nth(index).map(|j| {
                MiningEvent::Preflighted(
                    j.clone(),
                    match value {
                        Some("future") => MempoolDisposition::Future,
                        Some("invalid") => MempoolDisposition::Invalid,
                        Some("unavailable") => MempoolDisposition::Unavailable,
                        _ => MempoolDisposition::Ready,
                    },
                    BTreeMap::from([("a".into(), 200), ("b".into(), 200), ("c".into(), 200)]),
                )
            }),
            "tip" => Some(MiningEvent::TipMoved(TipMove {
                tip_cid: value.unwrap_or("A").into(),
                confirmed: BTreeSet::new(),
                returned: vec![],
                left: vec![],
            })),
            "confirm" => Some(MiningEvent::TipMoved(TipMove {
                tip_cid: value.unwrap_or("B").into(),
                confirmed: [content_id(&transactions[index % transactions.len()]).unwrap()].into(),
                returned: vec![],
                left: vec![],
            })),
            "template" => Some(MiningEvent::TemplateRequested(
                id,
                Box::new(TemplateRequest {
                    reward_recipient: value.map(str::to_owned),
                    ..Default::default()
                }),
            )),
            "built" => builds.iter().rev().nth(index).map(|j| {
                MiningEvent::TemplateBuilt(
                    Box::new(j.clone()),
                    if value == Some("fail") {
                        None
                    } else {
                        Some(Box::new(TemplateBuild {
                            work_id: format!("w{}", j.id),
                            block: block.clone(),
                            search_target: block.target,
                            targets: vec![block.target],
                            digest: String::new(),
                            chains: vec![],
                        }))
                    },
                )
            }),
            "submit" => Some(MiningEvent::SubmitWork {
                reply_id: id,
                work_id: format!("w{}", builds.iter().rev().nth(index).map_or(0, |j| j.id)),
                nonce: 0,
            }),
            "refuse" => Some(MiningEvent::PolicyRefused {
                tip_cid: value.unwrap_or("A").into(),
                cids: vec![content_id(&transactions[index % transactions.len()]).unwrap()],
            }),
            _ => panic!(),
        };
        let effects = event.map(|e| state.step(e, now)).unwrap_or_default();
        let encoded:Vec<_>=effects.into_iter().map(|effect|match effect {
 MiningEffect::PoolChanged(d)=>json!({"kind":"pool","added":d.added.iter().map(|i|&i.cid).collect::<Vec<_>>(),"journaled":d.journaled.iter().map(|i|&i.cid).collect::<Vec<_>>(),"removed":d.removed}),
 MiningEffect::TransactionAdmitted{reply_id,cid,count,bytes}=>json!({"kind":"admitted","id":reply_id,"cid":cid,"count":count,"bytes":bytes}),
 MiningEffect::TransactionRefused(id,e)=>json!({"kind":"refused","id":id,"error":error(e)}),
 MiningEffect::AnnounceTransaction(cid)=>json!({"kind":"announce","cid":cid}),
 MiningEffect::Preflight(j)=>{let value=json!({"kind":"preflight","id":j.id,"cid":j.cid,"tip":j.tip_cid,"version":j.pool_version,"policies":j.checks_policies,"awaited":j.awaited});preflights.push(j);value},
 MiningEffect::BuildTemplate(j)=>{let value=json!({"kind":"build","id":j.id,"tip":j.tip_cid,"version":j.pool_version,"transactions":j.transactions.iter().map(|tx|content_id(tx).unwrap()).collect::<Vec<_>>()});builds.push(j);value},
 MiningEffect::TemplateIssued(id,t)=>json!({"kind":"issued","id":id,"work":t.work_id,"tip":t.tip_cid,"version":t.pool_version}),
 MiningEffect::TemplateRefused(id,e)=>json!({"kind":"templateRefused","id":id,"error":error(e)}),
 MiningEffect::WorkRefused(id,e)=>json!({"kind":"workRefused","id":id,"error":error(e)}),
 MiningEffect::Mined(id,b)=>json!({"kind":"mined","id":id,"cid":content_id(&b).unwrap()}),
 MiningEffect::ReturnTransactions{left,carried}=>json!({"kind":"returned","left":left,"carried":carried}),
 }).collect();
        let observed = json!({"effects":encoded,"tip":state.tip_cid(),"items":state.mempool().items().iter().map(|i|&i.cid).collect::<Vec<_>>(),"version":state.mempool().version(),"journaled":state.journaled(),"pending":state.pending_admissions(),"origins":state.pending_origins(),"peer":state.pending_peer_admissions(),"submitted":state.pending_submitted(),"returned":state.pending_returned(),"waiting":state.waiting_template_requests(),"outstanding":state.outstanding_preflights(),"templates":state.templates().count()});
        assert_eq!(
            observed, fixture["observations"][number],
            "turn {number} {c}"
        );
    }
}

/// The tip moving while a template is built neither refuses nor restarts it:
/// everyone waiting gets the work it made, on the tip it read, and that work
/// can still be submitted later.
#[test]
fn a_build_is_answered_whatever_the_tip_is_when_it_lands() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/swift-mining.json")).unwrap();
    let block: Block = lattice_cashew::cbor::decode(
        &STANDARD
            .decode(fixture["input"]["block"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    let mut state = MiningState::new("old".into(), None, MiningConfig::default());
    let mut effects = state.step(MiningEvent::TemplateRequested(41, Box::default()), 0);
    let MiningEffect::BuildTemplate(job) = effects.pop().unwrap() else {
        panic!()
    };
    assert!(
        state
            .step(MiningEvent::TemplateRequested(42, Box::default()), 0)
            .is_empty()
    );
    state.step(
        MiningEvent::TipMoved(TipMove {
            tip_cid: "new".into(),
            confirmed: BTreeSet::new(),
            returned: vec![],
            left: vec![],
        }),
        1,
    );
    let build = TemplateBuild {
        work_id: "work".into(),
        search_target: UInt256([255; 32]),
        targets: vec![],
        block,
        digest: String::new(),
        chains: vec![],
    };
    let answered: Vec<_> = state
        .step(
            MiningEvent::TemplateBuilt(Box::new(job), Some(Box::new(build))),
            2,
        )
        .into_iter()
        .map(|effect| match effect {
            MiningEffect::TemplateIssued(id, work) => (id, work.tip_cid),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(answered, [(41, "old".to_owned()), (42, "old".to_owned())]);
    let solved = state.step(
        MiningEvent::SubmitWork {
            reply_id: 43,
            work_id: "work".into(),
            nonce: 7,
        },
        i64::MAX,
    );
    assert!(matches!(solved[..], [MiningEffect::Mined(43, _)]));
}
