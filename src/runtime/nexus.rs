//! The public Nexus chain, as the Swift node ships it: its genesis, and the
//! seeds a node with no peers configured finds the network through. A seed is
//! accepted by its key and trusted with nothing.
use ivy_core::PeerEndpoint;
use lattice_cashew::{Header, Volume};
use lattice_primitives::*;
use lattice_validation::*;
use std::collections::BTreeMap;

pub const GENESIS_CID: &str = "bafyreiggtg4ezifboyekbf4gxst2jr3mpjqcxsbmopy7w6fp46g4ngpgxa";
/// Each seed's key, its name, and its address for when names do not resolve.
const SEEDS: [(&str, &str, &str); 4] = [
    (
        "139b8f3639e7c515417c63bd3a652a5c6fd4a1a2d0baed8e33ea63047995fe64",
        "seed1.lattice.build",
        "137.66.36.149",
    ),
    (
        "35edf67bfe3d612aeb1f0e25da9d3f0ced44dbf79d34f00c548cf9005be6eb7d",
        "seed2.lattice.build",
        "137.66.14.188",
    ),
    (
        "9cace839489acb30385a9f20025cb9d6365283c81dce14cadab26507065acd4e",
        "seed3.lattice.build",
        "137.66.16.78",
    ),
    (
        "57f80deb3b00da1b14b630638a4d0307be98126ec1d550476e4889087bb22d0f",
        "seed4.lattice.build",
        "169.155.61.57",
    ),
];
/// The seeds by name, and the same ones by address.
pub fn seeds() -> [Vec<PeerEndpoint>; 2] {
    let endpoint = |key: &str, host: &str| PeerEndpoint {
        public_key: key.into(),
        host: host.into(),
        port: 4001,
    };
    [
        SEEDS.iter().map(|(k, name, _)| endpoint(k, name)).collect(),
        SEEDS.iter().map(|(k, _, at)| endpoint(k, at)).collect(),
    ]
}
/// Everything its genesis block names, to start a node from.
pub fn genesis_volumes() -> anyhow::Result<Vec<lattice_cashew::SerializedVolume>> {
    let spec = ChainSpec {
        max_number_of_transactions_per_block: 5000,
        max_state_growth: 3_000_000,
        max_block_size: 1_000_000,
        premine: 175_320,
        target_block_time: 3_600_000,
        initial_reward: 1_048_576,
        halving_interval: 876_600,
        half_life: 120,
        wasm_policies: vec![],
    };
    let owner = crypto::create_address(
        "ed01fe416588df6e7fa5213c0d3e430f504bb5203172120c86b874826b55f53bdb7d",
    )?;
    let body = TransactionBody {
        account_actions: vec![AccountAction {
            owner,
            delta: spec.premine_amount().try_into()?,
        }],
        actions: vec![],
        deposit_actions: vec![],
        receipt_actions: vec![],
        withdrawal_actions: vec![],
        signers: vec![],
        nonce: 0,
        chain_path: vec!["Nexus".into()],
    };
    let tx = Transaction::new(BTreeMap::new(), Header::new(body)?);
    let source = BTreeMap::<String, Vec<u8>>::new();
    let result = GenesisTemplate {
        spec: &spec,
        transactions: &[tx],
        children: &BTreeMap::new(),
        parent_state: None,
        timestamp: 1791094799000,
        target: UInt256([255; 32]),
        nonce: 0,
        version: 1,
    }
    .build(&source)?;
    let mut built = result.block;
    built.prev_state = Volume::new(LatticeState::empty()?)?;
    built.parent_state = built.prev_state.clone();
    let block = Volume::new(built)?;
    anyhow::ensure!(block.0.raw_cid == GENESIS_CID, "built another genesis");
    Ok(lattice_cashew::volume::serialize_recursive(&block, &())?)
}
