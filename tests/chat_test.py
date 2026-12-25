"""채팅 서버/클라이언트 자동 테스트.
사용법: python chat_test.py <publish 폴더> <로그 json 저장 경로>
서버 1 + 클라이언트 3을 띄워 입장, 중복 닉네임, 채팅, 귓속말, 목록, 공지, 동시 전송,
동시 접속 제한(세마포어), 정상 종료(/quit), 강제 종료(kill), 서버 종료를 확인한다."""
import subprocess, threading, time, socket, struct, sys, json, re

sys.stdout.reconfigure(encoding='utf-8')
PUB = sys.argv[1]
SERVER = PUB + '/ChatServer.exe'
CLIENT = PUB + '/ChatClient.exe'
PORT = '9123'
outs, procs = {}, []

def spawn(name, exe, args):
    p = subprocess.Popen([exe] + args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    outs[name] = []; procs.append(p)
    def rd():
        for line in iter(p.stdout.readline, b''):
            outs[name].append(line.decode('cp949', 'replace').rstrip())
    threading.Thread(target=rd, daemon=True).start()
    return p

def send(p, text):
    p.stdin.write((text + '\r\n').encode('cp949')); p.stdin.flush()

try:
    srv = spawn('SERVER', SERVER, [PORT]); time.sleep(1.5)
    a = spawn('alice', CLIENT, ['127.0.0.1', PORT, '철수']); time.sleep(0.7)
    b = spawn('bob', CLIENT, ['127.0.0.1', PORT, '영희']); time.sleep(0.7)
    c = spawn('carol', CLIENT, ['127.0.0.1', PORT, '철수']); time.sleep(0.5)   # 중복 닉네임
    send(c, '민수'); time.sleep(0.7)

    send(a, '안녕하세요! 철수입니다'); time.sleep(0.4)
    send(b, '반가워요 ^^'); time.sleep(0.4)
    send(c, '/w 철수 비밀 이야기'); time.sleep(0.4)
    send(c, '/w 없는사람 hi'); time.sleep(0.4)
    send(b, '/list'); time.sleep(0.4)
    send(srv, '서버 점검 공지입니다'); time.sleep(0.4)
    send(srv, '/list'); time.sleep(0.4)

    def burst(p, tag):
        for i in range(50): send(p, f'{tag}-{i}')
    ts = [threading.Thread(target=burst, args=(p, t)) for p, t in ((a, 'A'), (b, 'B'), (c, 'C'))]
    [t.start() for t in ts]; [t.join() for t in ts]; time.sleep(2)

    def raw_nick(s, nick):
        body = nick.encode('utf-8'); s.sendall(struct.pack('>iB', len(body), 1) + body)
    def raw_recv(s):
        h = b''
        while len(h) < 5: h += s.recv(5 - len(h))
        n, t = struct.unpack('>iB', h); body = b''
        while len(body) < n: body += s.recv(n - len(body))
        return t, body.decode('utf-8')
    raws = []
    for i in range(8):
        s = socket.create_connection(('127.0.0.1', int(PORT))); s.settimeout(3); raws.append(s)
        time.sleep(0.15)
        if i < 7: raw_nick(s, f'bot{i}')
    time.sleep(0.5)
    print('11번째 접속 응답:', raw_recv(raws[-1]))
    for s in raws: s.close()
    time.sleep(1)

    send(b, '/quit'); time.sleep(0.7)
    a.kill(); time.sleep(0.7)
    send(srv, '/quit'); time.sleep(1.5)

    for name in ('SERVER', 'alice', 'bob', 'carol'):
        lines = outs[name]
        print(f'\n######## {name} ({len(lines)} lines)')
        print('\n'.join(l for l in lines if not re.search(r': [ABC]-\d+$', l)))
        for t in 'ABC':
            got = [int(m.group(1)) for l in lines if (m := re.search(rf': {t}-(\d+)$', l))]
            if got: print(f'  [동시 전송 {t}] {len(got)}개 수신, 순서 유지={got == sorted(got)}')
    json.dump(outs, open(sys.argv[2], 'w', encoding='utf-8'), ensure_ascii=False, indent=0)
finally:
    for p in procs:
        if p.poll() is None: p.kill()
