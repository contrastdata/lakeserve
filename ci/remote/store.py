"""Read-only local S3 range service. Delay per GET + per-request bandwidth. Log HTTP ranges."""
import os, sys, pathlib, hashlib, asyncio, time, json, xml.sax.saxutils, mmap
from aiohttp import web
root=pathlib.Path(os.environ['R'])
wh=pathlib.Path(os.getenv('TEST_WH',root/'warehouse')).resolve()
old=wh.as_uri()
new='s3://bloom-check/'
new+='w'*(len(old)-len(new))
assert len(old)==len(new)
(root/'s3-uri').write_text(new)
items={}
tags={}
for f in wh.rglob('*'):
    if f.is_file() and f.stat().st_size:
        key=new[5:]+'/'+str(f.relative_to(wh))
        if f.suffix=='.parquet':
            with f.open('rb') as reader: data=mmap.mmap(reader.fileno(),0,access=mmap.ACCESS_READ)
        else:
            data=f.read_bytes().replace(old.encode(),new.encode())
        items[key]=data
        tags[key]='"'+hashlib.md5(key.encode()+str(len(data)).encode()).hexdigest()+'"'
print('objects',len(items),flush=True)
log=(root/'trace.jsonl').open('w')
delay=int(sys.argv[1])/1000
rate=float(sys.argv[2])*1024*1024
(root/'settings').write_text(json.dumps([delay*1000,rate/1024/1024]))
async def query(request):
    key=request.path.lstrip('/')
    if 'list-type' in request.query:
        prefix=request.query.get('prefix','')
        parts=['<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">','<Name>bloom-check</Name>','<IsTruncated>false</IsTruncated>']
        for k,v in items.items():
            if k.startswith('bloom-check/'+prefix):
                short=k[len('bloom-check/'):]
                parts.append(f'<Contents><Key>{xml.sax.saxutils.escape(short)}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>{tags[k]}</ETag><Size>{len(v)}</Size><StorageClass>STANDARD</StorageClass></Contents>')
        parts.append('</ListBucketResult>')
        return web.Response(text=''.join(parts),content_type='application/xml')
    if key not in items:
        print('not found',key,flush=True)
        raise web.HTTPNotFound()
    data=items[key]
    n=len(data)
    head=request.method=='HEAD'
    hdr={'ETag':tags[key],'Last-Modified':'Thu, 01 Jan 2026 00:00:00 GMT','Accept-Ranges':'bytes'}
    if request.headers.get('If-None-Match')==tags[key]:
        return web.Response(status=304,headers=hdr)
    start,end,step=request.http_range.indices(n)
    status=200
    if 'Range' in request.headers:
        if start>=n: raise web.HTTPRequestRangeNotSatisfiable()
        hdr['Content-Range']=f'bytes {start}-{end-1}/{n}'
        status=206
    size=0 if head else end-start
    print(json.dumps([time.monotonic(),request.method,key.split('/')[-1],start,size,n]),file=log,flush=True)
    hdr['Content-Length']=str(end-start)
    await asyncio.sleep(delay)
    resp=web.StreamResponse(status=status,headers=hdr)
    await resp.prepare(request)
    if not head:
        a=start
        tick=time.monotonic()
        while a<end:
            b=min(end,a+65536)
            tick+=(b-a)/rate
            if tick>time.monotonic(): await asyncio.sleep(tick-time.monotonic())
            await resp.write(data[a:b])
            a=b
    await resp.write_eof()
    return resp
app=web.Application()
app.router.add_get('/{rest:.*}',query)
web.run_app(app,host='127.0.0.1',port=19764,access_log=None)
