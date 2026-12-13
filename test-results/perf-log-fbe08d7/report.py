"""Render comparisons after verify.py."""
import csv
from pathlib import Path
root=Path(__file__).resolve().parent
def read(name):
    with (root/name).open() as f:
        return list(csv.DictReader(f))
data={(r['metric'],r['function'],r['group'],r['round']):r for r in read('latency-us.csv')}
groups='G1 G2 G3 G4'.split()
rates={r['group']:r for r in read('pass.csv') if r['round']=='all'}
def val(m,f,g,s='P50',scope='all'):
    return float(data[m,f,g,scope][s])
panels=[
    ('A · T22 → T23   P50','data_read','A'),
    ('A.T01 → D.T25   P50','端到端','链'),
    ('B · T05 → T21   P95','dispatch_enqueue','B'),
    ('C · T05 → T21   P95','dispatch_enqueue','C')]
svg=['<svg xmlns="http://www.w3.org/2000/svg" width="960" height="490" font-family="sans-serif" fill="#182c45"><rect width="960" height="490" fill="#f5f8fb"/>']
def label(x,y,s,size=16):
    svg.append(f'<text x="{x}" y="{y}" font-size="{size}">{s}</text>')
for i,(title,m,f) in enumerate(panels):
    x,y=20+480*(i%2),35+240*(i//2)
    label(x,y,title+' (µs)',19)
    v=[val(m,f,g,'P95' if i>=2 else 'P50') for g in groups]
    scale=300/max(v+[1000] if i>=2 else v)
    for k,(g,t,color) in enumerate(zip(groups,v,['#64748b','#008273','#5476ba','#6244ab'])):
        yy=y+39+42*k
        label(x,yy,g)
        svg.append(f'<rect x="{x+36}" y="{yy-16}" width="{scale*t}" height="20" rx="3" fill="{color}"/>')
        label(x+44+scale*t,yy,f'{t:.3f}')
    if i>=2:
        xx=x+36+1000*scale
        svg.append(f'<path d="M{xx} {y+16}v160" stroke="#bf3e22" stroke-width="2" stroke-dasharray="4 3"/>')
        label(xx-20,y+195,'1000',14)
(root/'compare.svg').write_text('\n'.join(svg+['</svg>']))
with (root/'tables.md').open('w') as out:
    def table(title,cols,rows):
        print('##',title,'\n',file=out)
        for row in [cols,['---']*len(cols),*rows]:
            print('|'+ '|'.join(map(str,row))+'|',file=out)
        print(file=out)
    print('# 四组对照（µs）\n',file=out)
    stats='N Mean Min P50 P95 P99 Max'.split()
    keys=[('dispatch_enqueue','B'),('dispatch_enqueue','C'),('端到端','链'),('data_read','A')]
    table('跨进程、整链与 A 执行准备',['指标','函数','组',*stats],
        [[m,f,g,*[data[m,f,g,'all'][s] for s in stats]] for m,f in keys for g in groups])
    table('严格小于 1000 µs（每函数 900 次）',list(next(iter(rates.values()))),[r.values() for r in rates.values()])
    table('相对 G1 的降幅（正值为改善）',['指标','函数','统计量',*groups[1:]],
        [[m,f,s,*[f'{100*(1-val(m,f,g,s)/val(m,f,"G1",s)):.2f}%' for g in groups[1:]]] for m,f in keys for s in stats[1:]])
    table('各轮 P50',['指标','函数','组','第一轮','第二轮','第三轮'],
        [[m,f,g,*[val(m,f,g,'P50',f'round-{n:02}') for n in range(1,4)]] for m,f in keys for g in groups])
    bench=read('bench-us.csv')
    table('PerfTrace 微基准（µs/op）',list(bench[0]),[r.values() for r in bench])
    gap=read('gap-us.csv')
    table('相同节点 P50 与差值',list(gap[0]),[r.values() for r in gap if r['stat']=='P50'])
