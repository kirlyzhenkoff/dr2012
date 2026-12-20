#!/usr/bin/env python3
"""Optional same-Wi-Fi game relay. No dependencies; ephemeral in-memory sessions."""
import argparse, json, os, secrets, socket, threading
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from pathlib import Path
os.chdir(Path(__file__).resolve().parent)
rooms={}; lock=threading.RLock()
def lan_ip():
    try:
        s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);s.connect(('192.0.2.1',9));ip=s.getsockname()[0];s.close();return ip
    except OSError:return '127.0.0.1'
class Handler(SimpleHTTPRequestHandler):
    def json(self,status,obj):
        body=json.dumps(obj,ensure_ascii=False).encode()
        self.send_response(status);self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    def do_GET(self):
        p=urlparse(self.path);q=parse_qs(p.query)
        if p.path=='/api/health':return self.json(200,{'ok':True,'lan':f'http://{lan_ip()}:{self.server.server_port}/'})
        if p.path=='/api/poll':
            with lock:
                r=rooms.get(q.get('room',[''])[0]);token=q.get('token',[''])[0];role=r and r['tokens'].get(token)
                if not role:return self.json(403,{'error':'Войдите снова'})
                v=r['views'].get(role)
                return self.json(200,{'view':v})
        if p.path=='/api/host':
            with lock:
                r=rooms.get(q.get('room',[''])[0]);token=q.get('token',[''])[0]
                if not r or token!=r['host']:return self.json(403,{'error':'Комната недоступна'})
                votes=r['votes'];r['votes']=[]
                return self.json(200,{'roles':list(set(r['tokens'].values())), 'votes':votes})
        if p.path.startswith('/api/'):return self.json(404,{'error':'Не найдено'})
        super().do_GET()
    def do_POST(self):
        p=urlparse(self.path).path
        if not p.startswith('/api/'):return self.json(404,{'error':'Не найдено'})
        try:
            n=int(self.headers.get('Content-Length',0))
            if n>100000:return self.json(413,{'error':'Слишком много данных'})
            d=json.loads(self.rfile.read(n));room=str(d.get('room',''))
            with lock:
                if p=='/api/create':
                    if len(room)!=6 or not isinstance(d.get('pins'),dict):return self.json(400,{'error':'Некорректная комната'})
                    if room in rooms and rooms[room]['host']!=d.get('token'):return self.json(409,{'error':'Комната занята'})
                    token=secrets.token_urlsafe(24);rooms[room]={'host':token,'pins':d['pins'],'tokens':{},'views':d.get('views',{}),'votes':[]};return self.json(200,{'token':token})
                r=rooms.get(room)
                if not r:return self.json(404,{'error':'Комната не найдена'})
                if p=='/api/state':
                    if d.get('token')!=r['host']:return self.json(403,{'error':'Нет доступа'})
                    r['views']=d['views'];return self.json(200,{'ok':True})
                if p=='/api/join':
                    role=next((k for k,v in r['pins'].items() if v==str(d.get('pin'))),None)
                    if not role:return self.json(403,{'error':'Неверный код участника'})
                    r['tokens']={k:v for k,v in r['tokens'].items() if v!=role}
                    token=secrets.token_urlsafe(24);r['tokens'][token]=role;return self.json(200,{'token':token,'view':r['views'].get(role)})
                if p=='/api/vote':
                    role=r['tokens'].get(d.get('token'));v=r['views'].get(role,{})
                    if not role:return self.json(403,{'error':'Нет доступа'})
                    if v.get('phase')!='blitz' or v.get('index')!=d.get('index') or v.get('submitted') or v.get('reveal') or d.get('choice') not in (0,1):return self.json(409,{'error':'Голос уже принят или вопрос закрыт'})
                    r['votes'].append({'role':role,'index':d['index'],'choice':d['choice']});return self.json(200,{'ok':True})
            return self.json(404,{'error':'Не найдено'})
        except Exception:return self.json(400,{'error':'Неверный запрос'})
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--port',type=int,default=8000);args=p.parse_args()
    print(f'Ведущий: http://127.0.0.1:{args.port}/\nТелефоны по Wi-Fi: http://{lan_ip()}:{args.port}/',flush=True)
    ThreadingHTTPServer(('0.0.0.0',args.port),Handler).serve_forever()
