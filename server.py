import asyncio, ssl, secrets, os, re
rooms={}; pending={}; alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789'
async def line(r):
    return (await asyncio.wait_for(r.readline(),10)).decode('ascii').strip().split()
async def send(w,s):
    w.write((s+'\n').encode()); await w.drain()
async def pipe(r,w):
    while data:=await r.read(16384):
        w.write(data); await w.drain()
async def handle(r,w):
    room=None; code=None; token=None; host=False
    try:
        cmd=await line(r)
        if cmd==['HOST']:
            if len(rooms)>=64: raise ValueError('busy')
            code=''.join(secrets.choice(alphabet) for _ in range(10))
            while code in rooms: code=''.join(secrets.choice(alphabet) for _ in range(10))
            room={'writer':w,'count':0,'tokens':set()}; rooms[code]=room; host=True
            await send(w,'OK '+code)
            while await r.read(1024): pass
        elif len(cmd)==2 and cmd[0]=='JOIN':
            code=cmd[1]; room=rooms.get(code)
            if not room or room['count']>=7: await send(w,'ERR Lobby nicht erreichbar'); return
            token=secrets.token_hex(24); future=asyncio.get_running_loop().create_future(); pending[token]=future; room['tokens'].add(token); room['count']+=1
            try:
                await send(room['writer'],'PEER '+token)
                hr,hw,done=await asyncio.wait_for(future,12)
                await send(w,'OK'); await send(hw,'OK')
                tasks=[asyncio.create_task(pipe(r,hw)),asyncio.create_task(pipe(hr,w))]
                try: await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
                finally:
                    for t in tasks: t.cancel()
                    await asyncio.gather(*tasks,return_exceptions=True); done.set()
            finally:
                room['count']-=1; room['tokens'].discard(token); pending.pop(token,None)
        elif len(cmd)==2 and cmd[0]=='PAIR':
            f=pending.get(cmd[1]);
            if not f or f.done(): await send(w,'ERR expired'); return
            done=asyncio.Event(); f.set_result((r,w,done)); await done.wait()
        else: await send(w,'ERR protocol')
    except (Exception, asyncio.CancelledError): pass
    finally:
        if host:
            rooms.pop(code,None)
            for t in room['tokens']:
                f=pending.get(t)
                if f and not f.done(): f.cancel()
        w.close()
        try: await w.wait_closed()
        except Exception: pass
async def main():
    ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.minimum_version=ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(os.environ['TLS_CERT'],os.environ['TLS_KEY'])
    server=await asyncio.start_server(handle,'0.0.0.0',int(os.getenv('PORT','443')),ssl=ctx,limit=4096,ssl_handshake_timeout=10)
    async with server: await server.serve_forever()
if __name__=='__main__': asyncio.run(main())
