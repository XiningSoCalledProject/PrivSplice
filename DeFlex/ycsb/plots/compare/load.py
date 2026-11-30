import pandas as pd
D='data/'
def ld(n, sysname, tag):
    d=pd.read_csv(D+n); d['sys']=sysname; d['cfg']=tag; return d
def dp(n):   # (11/05/26) DP-ORAM baseline, added when its results exist
    import os
    if not os.path.exists(D+n): return []
    x=ld(n,'DP-ORAM',''); x['cfgs']='S'+x.shards.astype(str)+' K'+x.inflight.astype(str); return [x]
def all9():
    d=ld('deflex_9.csv','DeFlex','')
    d['cfgs']='E'+d.shards.astype(str)+' K'+d.inflight.astype(str)
    o=ld('oasis_9.csv','OasisDB','default'); ot=ld('oasis_tuned_9.csv','OasisDB','tuned')
    for x in (o,ot): x['cfgs']=x.cfg+' P'+x.shards.astype(str)+' K'+x.inflight.astype(str)
    s=ld('snoopy_9.csv','Snoopy','')
    s['cfgs']='S'+s.shards.astype(str)+' L'+s.lbs.astype(str)+' K'+s.inflight.astype(str)
    return pd.concat([d,o,ot,s]+dp('dporam_9.csv'),ignore_index=True)
def all2():
    d=ld('deflex_2.csv','DeFlex',''); o=ld('oasis_2.csv','OasisDB','default'); ot=ld('oasis_tuned_2.csv','OasisDB','tuned'); s=ld('snoopy_2.csv','Snoopy','')
    return pd.concat([d,o,ot,s]+dp('dporam_2.csv'),ignore_index=True)
