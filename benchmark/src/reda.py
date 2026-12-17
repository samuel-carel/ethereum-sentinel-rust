"""Benchmark Ethereum Sentinel. Run python src/reda.py -h."""
import argparse, csv, json, random, time, asyncio, os
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
NAMES = ['europe', 'america', 'reference']

def simulate(folder, n):
    folder.mkdir(parents=True, exist_ok=False)
    for seed, (name, mean, coverage) in enumerate(zip(NAMES,[80,110,135],[.95,.92,.98])):
        rng = random.Random(42+seed)
        with (folder/(name+'.jsonl')).open('w') as f:
            for i in range(n):
                if rng.random() > coverage:
                    continue
                t = 1764673402000000 + i*10000 + max(0,int(rng.gauss(mean,45)*1000))
                row = dict(hash=f'0x{i:064x}', ts_us=t, sentinel=name, region=name,
                           kind='broadcast',first_seen=True)
                if seed != 2 and rng.random()<.6:
                    print(json.dumps(dict(row,kind='announcement')),file=f)
                    row.update(kind='pooled',first_seen=False,ts_us=t+rng.randint(5000,90000))
                print(json.dumps(row),file=f)

def read(folder,name,full):
    import pandas as pd
    seen={}
    path=folder/(name+'.jsonl')
    with path.open() as f:
        for i,line in enumerate(f,1):
            try:
                r=json.loads(line)
                h=r['hash'].lower()
                t=r['ts_us']
                if len(h)!=66 or not h.startswith('0x') or type(t)!=int or t<=0:
                    raise ValueError()
                int(h[2:],16)
                if full and r.get('kind') not in ('broadcast','pooled'):
                    continue
                if h not in seen or t<seen[h]:
                    seen[h]=t
            except Exception as e:
                raise ValueError(f'{path}, ligne {i} invalide') from e
    if not seen:
        raise ValueError(f'{path} : aucune observation compatible avec ce mode')
    return pd.Series(seen,name=name,dtype='Int64')

def analyze(folder,full,label):
    import pandas as pd
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    df=pd.concat([read(folder,name,full) for name in NAMES],axis=1)
    df.index.name='hash'
    df['best']=df[['europe','america']].min(axis=1)
    ref=df.reference.count()
    common=df.dropna().index
    print('Témoin',ref,'| Uniquement sentinelles',df.reference.isna().sum(),'| Commun aux trois',len(common))
    if not len(common):
        print('Attention : aucun hash commun aux trois sources')
    out=ROOT/'results'/label/('corps' if full else 'detection')/datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    out.mkdir(parents=True)
    stats=[]
    fig,axes=plt.subplots(1,2,figsize=(12,5))
    for name,color in zip(['europe','america','best'],['#3556ad','#e27037','#008672']):
        gain=(df.reference-df[name])/1000
        df['gain_'+name+'_ms']=gain
        g=gain.dropna().astype(float)
        if g.empty:
            print(name,'aucun hash partagé')
            stats.append(dict(source=name,n=0,couverture_pct=0))
            continue
        stats.append(dict(source=name,n=len(g),couverture_pct=100*len(g)/ref,
             mediane_ms=g.median(),p05_ms=g.quantile(.05),p95_ms=g.quantile(.95),
             avance_pct=100*(g>0).mean(),mediane_commune_ms=g.loc[common].median()))
        if len(common):
            x=g.loc[common].sort_values()
            axes[1].plot(x,[100*i/len(x) for i in range(1,len(x)+1)],label=name,color=color)
    s=pd.DataFrame(stats)
    print(s.round(3).to_string(index=False))
    s.to_csv(out/'stats.csv',index=False)
    df.to_csv(out/'transactions.csv')
    axes[0].bar(s.source,s.couverture_pct,color=['#3556ad','#e27037','#008672'])
    axes[0].set(ylim=(0,105),ylabel='Transactions du témoin (%)',title='Couverture')
    axes[1].axvline(0,color='gray',ls='--')
    axes[1].set(xlabel='Gain (ms) · positif = avance',ylabel='Part cumulée (%)',title=f'Hashes communs aux trois sources (n={len(common)})')
    if len(common): axes[1].legend()
    fig.suptitle(label+' · '+('Corps complets' if full else 'Première détection'))
    fig.tight_layout()
    fig.savefig(out/'benchmark.png',dpi=160)
    print(out)

async def collect(folder):
    import websockets
    folder.mkdir(parents=True,exist_ok=True)
    async with websockets.connect(os.environ['ETH_WS']) as ws:
        await ws.send(json.dumps(dict(jsonrpc='2.0',id=1,method='eth_subscribe',params=['newPendingTransactions'])))
        ack=json.loads(await asyncio.wait_for(ws.recv(),15))
        if 'result' not in ack: raise RuntimeError(ack)
        with (folder/'reference.jsonl').open('x',buffering=1) as f:
            print('Abonnement actif. Ctrl+C pour terminer.')
            async for msg in ws:
                ts=time.time_ns()//1000
                p=json.loads(msg).get('params',{})
                if p.get('subscription')!=ack['result']: continue
                h=p['result']
                if isinstance(h,dict): h=h['hash']
                print(json.dumps(dict(hash=h,ts_us=ts,kind='rpc_pending',sentinel='reference')),file=f)

def monitor(pid):
    import psutil
    p=psutil.Process(pid)
    out=ROOT/'results'
    out.mkdir(exist_ok=True)
    path=out/f'monitor-{pid}-{time.time_ns()}.csv'
    print(path)
    with path.open('x',buffering=1) as f:
        w=csv.writer(f)
        w.writerow(['ts_us','cpu_pct_process','rss_MiB','host_rx_bytes','host_tx_bytes'])
        while p.is_running():
            cpu=p.cpu_percent(interval=5)
            net=psutil.net_io_counters()
            w.writerow([time.time_ns()//1000,cpu,p.memory_info().rss/2**20,net.bytes_recv,net.bytes_sent])

if __name__=='__main__':
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument('action',choices=['demo','analyze','collect','monitor'])
    a.add_argument('--folder',type=Path)
    a.add_argument('--full',action='store_true')
    a.add_argument('--n',type=int,default=100000)
    a.add_argument('--pid',type=int)
    args=a.parse_args()
    try:
        if args.action=='demo':
            d=ROOT/'data'/'simulated'/str(time.time_ns())
            simulate(d,args.n)
            analyze(d,False,'SIMULATION')
            analyze(d,True,'SIMULATION')
        elif args.action=='monitor':
            if not args.pid: a.error('--pid requis')
            monitor(args.pid)
        else:
            if not args.folder: a.error('--folder requis')
            if args.action=='collect': asyncio.run(collect(args.folder))
            else: analyze(args.folder,args.full,'IMPORT-'+args.folder.resolve().name)
    except KeyboardInterrupt:
        print('Arrêt demandé')
