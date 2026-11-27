import asyncio, os
from aiohttp import web, WSMsgType
from server import handle

async def start(app):
    app['tcp'] = await asyncio.start_server(handle, '127.0.0.1', 0, limit=4096)
async def stop(app):
    app['tcp'].close(); await app['tcp'].wait_closed()
async def socket(request):
    ws=web.WebSocketResponse(max_msg_size=65536, heartbeat=30)
    await ws.prepare(request)
    r,w=await asyncio.open_connection('127.0.0.1',request.app['tcp'].sockets[0].getsockname()[1])
    async def incoming():
        async for msg in ws:
            if msg.type==WSMsgType.BINARY:
                w.write(msg.data); await w.drain()
            else: break
    async def outgoing():
        while data:=await r.read(16384): await ws.send_bytes(data)
    tasks=[asyncio.create_task(incoming()),asyncio.create_task(outgoing())]
    try: await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks: task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        w.close(); await w.wait_closed(); await ws.close()
    return ws
app=web.Application(); app.on_startup.append(start); app.on_cleanup.append(stop)
app.router.add_get('/',lambda r:web.Response(text='Guilty As Hell relay ready'))
app.router.add_get('/ws',socket)
if __name__=='__main__': web.run_app(app,host='0.0.0.0',port=int(os.getenv('PORT','8080')))
