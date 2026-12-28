#!/usr/bin/env python3
"""Compare the Swift 7.1.1 and Rust metric renderers; no network required.

Help texts are not compared: this node's sync latches hold nothing back yet."""
import json
import pathlib
import re
import subprocess
import sys
import tempfile

rust = pathlib.Path(__file__).resolve().parents[1]
swift = pathlib.Path(sys.argv[1]).resolve()
commit = "3b8f912d500fc2211769a360db37c7c30450bf01"


def source(path):
    text = subprocess.check_output(["git", "show", f"{commit}:Sources/{path}"], cwd=swift, text=True)
    return text.replace("import LatticeNodeCore\n", "")


# The mining histograms are not in this node yet: only their shape is needed.
mining = '''
enum MiningMetrics {
    static let bounds: [Double] = []
    struct Histogram { struct Snapshot { let cumulative: [Int], seconds: Double, count: Int } }
    struct Snapshot { let templates, submissions: [(outcome: String, Histogram.Snapshot)], staleSubmissions: Int }
}
'''
samples = r'''
func chain(_ path: [String], _ validated: UInt64?, _ weighed: UInt64?, behind: Bool) -> NodeMetricsSample.Chain {
    .init(path: path, validatedTipHeight: validated, weighedTipHeight: weighed, tipAdvancedAt: behind ? 100.5 : nil,
          blockedOn: behind ? "bodies" : "parent", synced: behind, headersSynced: behind, jobsQueued: behind ? 2 : 0)
}
func sample(_ chains: [NodeMetricsSample.Chain], _ peers: Int, _ transactions: Int, _ start: Double) -> NodeMetricsSample {
    .init(chainPath: ["Nexus"], validatedTipHeight: chains[0].validatedTipHeight, weighedTipHeight: chains[0].weighedTipHeight,
          overlayPeers: peers, mempoolTransactions: transactions, processStartTime: Date(timeIntervalSince1970: start), chains: chains)
}
let samples = [
    sample([chain(["Nexus"], 12, 15, behind: true)], 3, 7, 123.5),
    sample([chain(["Nexus"], nil, nil, behind: false)], 0, 0, 456.25),
    sample([chain(["Nexus"], 12, 15, behind: true), chain(["Nexus", "quote\"slash\\line\r\n"], UInt64.max, nil, behind: false)], 2, 4, 789.125),
]
print(String(data: try JSONSerialization.data(withJSONObject: samples.map(renderNodeMetrics)), encoding: .utf8)!)
'''
with tempfile.TemporaryDirectory(prefix="lattice-metrics-oracle-") as directory:
    progress = source("LatticeNodeCore/Chain/ChainProgress.swift").split("extension ChainCore")[0]
    files = {
        "ChainProgress.swift": progress,
        "MiningMetrics.swift": mining,
        "NodeMetrics.swift": source("LatticeNode/Observability/NodeMetrics.swift"),
        "main.swift": "import Foundation\n" + samples,
    }
    for name, text in files.items():
        (pathlib.Path(directory) / name).write_text(text)
    subprocess.check_call(["swiftc", *files, "-o", "oracle"], cwd=directory)
    expected = json.loads(subprocess.check_output([f"{directory}/oracle"], text=True))
actual = json.loads(subprocess.check_output(["cargo", "run", "--locked", "--quiet", "--example", "metrics_samples"], cwd=rust, text=True))


def values(text):
    return re.sub(r"# HELP (\S+) .*", r"# HELP \1", text)


assert len(expected) == len(actual)
for swift_text, rust_text in zip(expected, actual):
    assert values(rust_text) == values(swift_text), f"Swift:\n{swift_text}\nRust:\n{rust_text}"
print("PASS: three Swift/Rust metric samples (behind, awaiting genesis, a child with escaped labels and u64 max)")
