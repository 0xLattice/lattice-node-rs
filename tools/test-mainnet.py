"""Follow the public network from genesis with a built node, mine on it, stop it
and start it again: test-mainnet.py <lattice-node> <folder of the miner's programs>
"""
import base64, json, os, pathlib, subprocess, sys, tempfile, time, urllib.request

sys.stdout.reconfigure(encoding='utf-8')
node, miner = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]).resolve()
exe = '.exe' if os.name == 'nt' else ''
# A space and an accent, as a Windows user name may have.
home = pathlib.Path(tempfile.mkdtemp(prefix='Zoë mines '))
base = 'http://127.0.0.1:18097'
(home / 'node.json').write_text(json.dumps({
    'directory': 'data', 'identityKey': 'identity.key', 'listen': '127.0.0.1:0', 'rpc': base[7:], 'webSocketPort': 0}))


def get(url, headers={}, body=None):
    with urllib.request.urlopen(urllib.request.Request(url, data=body, headers=headers), timeout=20) as answer:
        return json.load(answer)


def ask(path, body=None):
    cookie = (home / 'data/.cookie').read_text().strip()
    return get(base + path, {'authorization': 'Basic ' + base64.b64encode(cookie.encode()).decode(),
                             'content-type': 'application/json'}, body)


def network():
    """The tips of the public nodes, which run the Swift node."""
    tips = {}
    for name in 'iad', 'ams', 'sjc':
        try:
            tip = get(f'https://lattice-mainnet-{name}.fly.dev/health')
            tips[tip['tipCID']] = int(tip['height'])
        except OSError as error:
            print(name, error)
    return tips


def start():
    process = subprocess.Popen([node, '--config', home / 'node.json'], stdout=subprocess.DEVNULL)
    for _ in range(300):
        try:
            return process, int(ask('/status')['height'])
        except OSError:
            assert process.poll() is None, f'the node ended with {process.returncode}'
            time.sleep(.2)
    process.kill()
    sys.exit('the node does not answer')


def stop(process):
    ask('/stop', b'{}')
    assert process.wait(30) == 0, process.returncode


began = time.time()
process, height = start()
while True:
    status, tips = ask('/status'), network()
    print(f"{time.time() - began:4.0f}s block {status['height']} of {max(tips.values(), default='?')}", flush=True)
    if status['tipCID'] in tips:
        break
    assert time.time() - began < 1500, 'it does not catch up'
    time.sleep(10)
caught_up = int(status['height'])

(home / 'miner.json').write_text(json.dumps({
    'worker': str(miner / f'lattice-miner-gpu{exe}'), 'workers': 1,
    'recipients': {'Nexus': ask('/api/block/latest')['rewardRecipient']}}))
with (home / 'miner.log').open('wb') as log:
    mining = subprocess.Popen(
        [miner / f'lattice-miner{exe}', 'run', '--node', base, '--cookie-file', home / 'data/.cookie',
         '--config', home / 'miner.json'],
        env={**os.environ, 'LATTICE_MINER_BACKEND': 'cpu'}, stdout=log, stderr=log)
time.sleep(30)
ended = mining.poll()
mining.terminate()
said = (home / 'miner.log').read_text('utf-8', 'replace')
print(said)
assert ended is None and 'recipients: Nexus=' in said, f'the miner ended with {ended}'
assert 'NOT MINING' not in said and 'worker 0 failed' not in said, 'it did not mine'

stop(process)
process, height = start()
assert height >= caught_up, f'it started again at {height}, not {caught_up}'
stop(process)
print('ok')
