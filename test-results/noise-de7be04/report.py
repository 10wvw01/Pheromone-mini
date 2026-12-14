import csv, runpy
from pathlib import Path
root=Path(__file__).resolve().parent
def read(name):
    with (root/name).open() as f:
        return list(csv.DictReader(f))
data={(r['section'],r['metric'],r['function'],r['group'],r['round']):r for r in read('latency-us.csv')}
groups='G0 G1 G2 G3 G4'.split()
rates={r['group']:r for r in read('pass.csv') if r['round']=='all'}
def val(m,f,g,s='P50',scope='all'):
    return float(data['chain' if f=='链' else 'level',m,f,g,scope][s])
panels=[('A.T01 → D.T25','端到端','链','P50'),('A.T01 → D.T25','端到端','链','P99')]
for metric in ['dispatch_enqueue','worker_wait','data_read','output_with_control']:
    for f in 'ADBC':
        panels.append((f+' · '+metric,metric,f,'P50'))
svg=['<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="2250" font-family="sans-serif" fill="#182c45"><rect width="1000" height="2250" fill="#f5f8fb"/>']
def label(x,y,s,size=16):
    svg.append(f'<text x="{x}" y="{y}" font-size="{size}">{s}</text>')
for i,(title,m,f,stat) in enumerate(panels):
    x,y=20+500*(i%2),35+250*(i//2)
    label(x,y,title+' '+stat+' (µs)',19)
    v=[val(m,f,g,stat) for g in groups]
    scale=310/max(v)
    for k,(g,t,color) in enumerate(zip(groups,v,['#64748b','#008273','#5476ba','#6244ab','#ae5229'])):
        yy=y+38+36*k
        label(x,yy,g)
        svg.append(f'<rect x="{x+36}" y="{yy-16}" width="{scale*t}" height="20" rx="3" fill="{color}"/>')
        label(x+44+scale*t,yy,f'{t:.3f}')
(root/'compare.svg').write_text('\n'.join(svg+['</svg>']))
h=runpy.run_path(str(root.parent/'chain-e2e-linux-20261212/scheduling-report.py'))
with (root/'tables.md').open('w') as out:
    def table(title,cols,rows):
        print("## "+title+"\n",file=out)
        for row in [cols,['---']*len(cols),*rows]:
            print('|'+ '|'.join(map(str,row))+'|',file=out)
        print(file=out)
    print('# 五组对照（µs）\n',file=out)
    stats='N Mean P50 P95 P99 Max'.split()
    keys=[('端到端','链')]+[('dispatch_enqueue',f) for f in 'ADBC']
    table('严格小于 1000 µs',list(next(iter(rates.values()))),[r.values() for r in rates.values()])
    for title,ref in [('G0',lambda i:'G0'),('上一组',lambda i:groups[i-1])]:
        table('相对'+title+'的降幅（正值为改善）',['指标','函数','统计量',*groups[1:]],
            [[m,f,s,*[f'{100*(1-val(m,f,g,s)/val(m,f,ref(i),s)):.2f}%' for i,g in enumerate(groups) if i]] for m,f in keys for s in stats[1:]])
    table('各轮 P50',['指标','函数','组','第一轮','第二轮','第三轮'],
        [[m,f,g,*[val(m,f,g,'P50',f'round-{n:02}') for n in range(1,4)]] for m,f in keys for g in groups])
    bench=read('bench-us.csv')
    table('PerfTrace 微基准（µs/op）',list(bench[0]),[r.values() for r in bench])
    gap=read('gap-us.csv')
    table('相同节点 P50 与差值',list(gap[0]),[r.values() for r in gap if r['stat']=='P50' and r['section'] in ('level','cross_steps','probe')])
    for section,title,functions,intervals in [
            ('chain','整链','链',[('端到端','A.T01','D.T25')]),
            ('level','函数分段','ABCD',[(m,f'T{i:02}',f'T{j:02}') for m,(i,j) in h['ANALYZER']['LEVEL'].items()]),
            *h['SECTIONS']]:
        rows=[]
        for m,i,j in intervals:
            for f in functions:
                for g in groups:
                    d=data.get((section,m,f,g,'all'),{})
                    rows.append([m,i+'→'+j,f,g,*[d.get(s,'N/A') for s in stats]])
        table(title,['指标','区间','函数','组',*stats],rows)
# Mean components are additive for the same 900 paths.
colors=['#444f70','#c07b28','#127872','#8470bf','#3477b3','#b24c5b']
bars=['<svg xmlns="http://www.w3.org/2000/svg" width="970" height="630" font-family="sans-serif" font-size="16" fill="#14263c"><rect width="970" height="630" fill="white"/>',
      '<text x="20" y="30" font-size="20">B / C · T05 → T21 · Mean (µs)</text>']
for n,(_,i,j) in enumerate(h['CROSS_GROUPS'][:-1]):
    x=18+157*n
    bars.append(f'<rect x="{x}" y="50" width="15" height="15" fill="{colors[n]}"/><text x="{x+19}" y="64">{i}→{j}</text>')
for k,g in enumerate(groups):
    for l,f in enumerate('BC'):
        y=95+k*108+l*44
        x=80
        bars.append(f'<text x="15" y="{y+20}">{g} {f}</text>')
        for n,(m,i,j) in enumerate(h['CROSS_GROUPS'][:-1]):
            v=float(data['cross_groups',m,f,g,'all']['Mean'])
            bars.append(f'<rect x="{x}" y="{y}" width="{v}" height="29" fill="{colors[n]}"><title>{i}→{j} {v} µs</title></rect>')
            x+=v
        bars.append(f'<text x="{x+9}" y="{y+20}">{val("dispatch_enqueue",f,g,"Mean"):.3f}</text>')
(root/'six.svg').write_text('\n'.join(bars+['</svg>'])+'\n')
p=root/'tables.md'; p.write_text(p.read_text().rstrip()+'\n')
