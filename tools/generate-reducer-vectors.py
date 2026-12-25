#!/usr/bin/env python3
"""Records what the Swift node's pool and mining reducers do on scripted turns.

    generate-reducer-vectors.py <checkout of lattice-node>

Adds the two recorders to that checkout, a scratch copy, and builds them there.
"""
import base64,json,pathlib,random,shutil,subprocess,sys,tempfile
repo=pathlib.Path(__file__).resolve().parents[1];swift=pathlib.Path(sys.argv[1]).resolve();fixtures=repo/'tests/fixtures'
manifest=swift/'Package.swift';text=manifest.read_text()
for name in ['MiningOracle','MempoolOracle']:
 target=swift/'Sources'/name;target.mkdir(exist_ok=True);shutil.copy(repo/f'tools/{name}.swift',target/'Oracle.swift')
 if name not in text:
  at='        .target(\n            name: "LatticeNodeCore"';dependencies=', '.join(['"LatticeNodeCore"']+[f'.product(name: "{p}", package: "{q}")' for p,q in [('Lattice','lattice'),('cashew','cashew'),('UInt256','UInt256')]])
  text=text.replace(at,f'        .executableTarget(name: "{name}", dependencies: [{dependencies}]),\n'+at,1)
manifest.write_text(text)
def record(name,data):
 with tempfile.TemporaryDirectory() as directory:
  path=pathlib.Path(directory)/'input.json';path.write_text(json.dumps(data))
  return json.loads(subprocess.check_output(['swift','run','-j','4','--package-path',str(swift),name,str(path)]))
def save(name,value):(fixtures/name).write_text(json.dumps(value,sort_keys=True,indent=1)+'\n')
def body(owner,nonce,amount,kind=0):
 b=dict(accountActions=[dict(owner=owner,delta=-amount)] if amount else [],actions=[],depositActions=[],receiptActions=[],withdrawalActions=[],signers=[owner],nonce=nonce,chainPath=['Nexus'])
 if kind==1:b['actions']=[dict(key='shared',newValue='v'+str(nonce))]
 if kind==2:b['depositActions']=[dict(demander=owner,amountDemanded=7,amountDeposited=amount//2,nonce=0)]
 if kind==3:b['receiptActions']=[dict(withdrawer=owner,demander='payee',directory='child',amountDemanded=4,nonce=0)]
 if kind==5:b['withdrawalActions']=[dict(withdrawer=owner,demander='payee',amountDemanded=7,amountWithdrawn=30,nonce=0)]
 if kind==4:b['actions']=[dict(key='large'+str(nonce),newValue='v'*800)]
 if kind==6:b['actions']=[dict(key='shared',oldValue='v1',newValue='v1')]
 return b
cases=[]
for mode in range(8):
 rng=random.Random(900+mode);ops=[];spec=dict(maxNumberOfTransactionsPerBlock=[1,2,5,100][mode%4],maxStateGrowth=3000,maxBlockSize=6000,premine=0,targetBlockTime=1000,initialReward=1024,halvingInterval=210000,halfLife=120,wasmPolicies=[])
 for i in range(90):
  if i%23==22:ops.append(dict(op='rebalance',balances={'a':rng.randrange(250),'b':rng.randrange(250),'c':rng.randrange(250)}));continue
  if i%19==18:ops.append(dict(op='remove',remove=[rng.randrange(i)]));continue
  if i==70:ops.append(dict(op='clear'));continue
  owner=rng.choice(['a','b','c']);b=body(owner,rng.randrange(8),rng.randrange(1,130),rng.randrange(7));op=dict(op='submit',body=b,at=rng.randrange(12),balances={'a':200,'b':220,'c':240})
  # A verdict from a tip since moved brings no balances.
  if rng.randrange(8)==0:del op['balances']
  ops.append(op)
 cases.append(dict(name=f'pool-{mode}',spec=spec,limits=dict(count=[2,5,20,100][mode%4],bytes=15000,signatures=64,floor=mode%3),operations=ops))
pools=record('MempoolOracle',cases);save('swift-mempool.json',pools)
bodies=[op['body'] for op in cases[0]['operations'] if op['op']=='submit'][:6];spec=cases[0]['spec']
wire=json.load(open(fixtures/'swift-wire.json'));row=next(r for r in wire if r['name']=='valid-5');block=json.loads(base64.b64decode(row['payload']))['entries'][0]['block']
commands=[]
def add(op,index=0,id=0,value=None):commands.append(dict(op=op,index=index,id=id,value=value,now=2000+len(commands)*100))
for args in [('receive',0,1,'peer'),('receive',0,2,'peer'),('receive',1,3,'peer'),('receive',0,4,'local'),('receive',1,5,'submitted'),('receive',2,6,'submitted'),('verdict',0,0,'ready'),('tip',0,0,'B'),('tip',0,0,'A'),('verdict',0,0,'invalid'),('template',0,7,'miner'),('template',0,8,'miner'),('built',0,0,'ready'),('submit',0,9,None)]:add(*args)
rng=random.Random(1701)
for i in range(600):
 op=rng.choice(['receive']*4+['verdict']*3+['tip','confirm','template','built','submit','refuse'])
 value={'receive':rng.choice(['local','peer','submitted','restored','returned']),'verdict':rng.choice(['ready','future','invalid','unavailable']),'tip':rng.choice(['A','B']),'confirm':rng.choice(['A','B']),'template':rng.choice(['miner','other']),'built':rng.choice(['ready','fail']),'refuse':rng.choice(['A','B'])}.get(op)
 add(op,rng.randrange(6 if op in ['receive','confirm','refuse'] else 8),i+10,value)
data=dict(spec=spec,bodies=bodies,commands=commands,block=block);turns=record('MiningOracle',data);save('swift-mining.json',dict(input=data,observations=turns))
print(sum(len(c['observations']) for c in pools),'pool operations,',len(turns),'mining turns')
