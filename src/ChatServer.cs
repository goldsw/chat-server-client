// ============================================================================
//  ChatServer.cs  -  멀티스레드 TCP 채팅 서버
//  게임네트워크기초 기말 과제 : 멀티스레드 TCP 채팅 프로그램
// ----------------------------------------------------------------------------
//  [프로그램 구조 - 스레드 구성]
//   ① 주 스레드(main)      : 서버 콘솔 명령 처리 (/list, /quit, 공지 입력)
//   ② Accept 스레드        : accept()로 클라이언트 접속을 받고, 클라이언트마다 스레드 생성
//   ③ 클라이언트 스레드 ×N : 각 클라이언트의 recv() 전담 (9회차 "멀티스레드 TCP 서버")
//   ④ 송신(Broadcast) 스레드: 송신 큐에 쌓인 메시지를 꺼내 send() 전담
//
//  [수업 내용 적용]
//  - 5회차  : socket() -> bind() -> listen() -> accept() -> recv()/send() -> closesocket()
//  - 7회차  : 이중 while문 서버는 한 번에 한 클라이언트만 처리 가능 + recv() 교착 문제
//             => 클라이언트마다 스레드를 만들어 동시에 여러 클라이언트를 처리 (9회차)
//  - 7회차  : try~catch~finally 예외 처리. 연결이 끊겨도 서버가 죽지 않고,
//             finally에서 반드시 소켓을 닫고 목록에서 제거
//  - 9회차  : 소켓과 연관된 주소 정보 얻기 (getpeername() => RemoteEndPoint)
//  - 9회차 스레드 동기화 기법 4가지 적용
//      · 임계 영역 : lock(clientsLock), lock(queueLock)   - 공유 자원(접속자 목록, 송신 큐)
//      · 이벤트    : AutoResetEvent queueEvent (자동 리셋) - "보낼 메시지가 생겼다"를 알림
//                    ManualResetEvent shutdownEvent (수동 리셋) - "서버 종료"를 모든 스레드에 알림
//      · 세마포어  : SemaphoreSlim slots - 동시 접속자 수를 MaxClients 명으로 제한
//      · (추가) Interlocked : 메시지 카운터를 원자적으로 증가 (수업의 money 예제 문제 해결)
//  - 11회차 소켓 옵션 : SO_REUSEADDR, SO_KEEPALIVE, SO_SNDTIMEO, TCP_NODELAY
// ============================================================================
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;

namespace FinalChat
{
    // 접속한 클라이언트 한 명의 정보
    class ClientInfo
    {
        public Socket Sock = null!;
        public IPEndPoint EndPoint = null!;  // 원격 IP 주소 + 원격 포트 번호
        public string Nick = "";
        public DateTime JoinTime;
    }

    // 송신 큐에 넣는 작업 하나. Target == null 이면 전체 전송(브로드캐스트)
    readonly struct SendJob
    {
        public readonly ClientInfo? Target;
        public readonly ClientInfo? Except;   // 전체 전송 시 제외할 대상
        public readonly PacketType Type;
        public readonly string Text;
        public SendJob(ClientInfo? target, ClientInfo? except, PacketType type, string text)
        { Target = target; Except = except; Type = type; Text = text; }
    }

    static class ChatServer
    {
        const int MaxClients = 10;          // 세마포어로 제한할 최대 동시 접속자 수
        const int MaxNickLength = 12;

        // ---------------- 공유 자원 + 동기화 객체 ----------------
        // [임계 영역] 접속자 목록 : 여러 클라이언트 스레드가 동시에 추가/삭제/조회
        static readonly List<ClientInfo> clients = new();
        static readonly object clientsLock = new();

        // [임계 영역 + 자동 리셋 이벤트] 송신 큐 : 생산자(클라이언트 스레드들) -> 소비자(송신 스레드)
        static readonly Queue<SendJob> sendQueue = new();
        static readonly object queueLock = new();
        static readonly AutoResetEvent queueEvent = new(false);      // 비신호 상태로 생성

        // [수동 리셋 이벤트] 서버 종료 신호 : 신호 상태가 되면 대기 중인 모든 스레드가 깨어남
        static readonly ManualResetEvent shutdownEvent = new(false);

        // [세마포어] 동시 접속자 수 제한 : 한정된 자원(접속 슬롯)에 접근하는 스레드 수 제한
        static readonly SemaphoreSlim slots = new(MaxClients, MaxClients);

        // [Interlocked] 원자적 연산으로 증가시키는 통계 값
        static int totalMessages = 0;

        // [임계 영역] 여러 스레드가 콘솔에 색을 바꿔가며 출력하므로 출력도 동기화
        static readonly object consoleLock = new();

        static Socket listenSock = null!;

        static void Main(string[] args)
        {
            Console.Title = "Final Chat Server";
            int port = args.Length > 0 && int.TryParse(args[0], out int p) ? p : PacketIO.Port;

            // ---- socket() ----
            listenSock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            // [11회차 SO_REUSEADDR] 서버를 껐다가 바로 다시 켤 때 bind() 오류 방지
            listenSock.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);

            try
            {
                // ---- bind() : INADDR_ANY + 포트 9000 ----
                listenSock.Bind(new IPEndPoint(IPAddress.Any, port));
                // ---- listen() : 포트 상태를 LISTENING 으로 변경 ----
                listenSock.Listen((int)SocketOptionName.MaxConnections); // SOMAXCONN
            }
            catch (SocketException e)
            {
                Log(ConsoleColor.Red, $"[오류] 서버 시작 실패 (포트 {port}): {e.Message}");
                return;
            }

            Log(ConsoleColor.Cyan, "==============================================");
            Log(ConsoleColor.Cyan, $"  멀티스레드 TCP 채팅 서버 시작 (포트 {port})");
            Log(ConsoleColor.Cyan, $"  최대 동시 접속 {MaxClients}명");
            Log(ConsoleColor.Cyan, "  명령: /list  /quit  (그 외 입력은 [공지]로 전송)");
            Log(ConsoleColor.Cyan, "==============================================");

            // ② Accept 스레드, ④ 송신 스레드 생성
            new Thread(AcceptLoop) { IsBackground = true, Name = "Accept" }.Start();
            new Thread(SenderLoop) { IsBackground = true, Name = "Sender" }.Start();

            // ① 주 스레드 : 서버 관리자 명령 처리
            ServerConsoleLoop();

            Shutdown();
        }

        // ------------------------------------------------------------------
        // ① 주 스레드 : 서버 콘솔 명령
        // ------------------------------------------------------------------
        static void ServerConsoleLoop()
        {
            while (true)
            {
                string? line = Console.ReadLine();
                if (line == null || line.Trim() == "/quit") break;
                line = line.Trim();
                if (line.Length == 0) continue;

                if (line == "/list")
                {
                    Log(ConsoleColor.Yellow, MakeUserList(detail: true));
                }
                else
                {
                    Enqueue(new SendJob(null, null, PacketType.System, $"[공지] {line}"));
                    Log(ConsoleColor.Yellow, $"[공지 전송] {line}");
                }
            }
        }

        // ------------------------------------------------------------------
        // ② Accept 스레드 : 접속을 받고 클라이언트마다 스레드 생성
        // ------------------------------------------------------------------
        static void AcceptLoop()
        {
            while (!shutdownEvent.WaitOne(0))
            {
                Socket clientSock;
                try
                {
                    // ---- accept() : 접속한 클라이언트와 통신할 새 소켓을 리턴 ----
                    clientSock = listenSock.Accept();
                }
                catch (SocketException) { break; }        // 서버 종료로 listen 소켓이 닫힘
                catch (ObjectDisposedException) { break; }

                var ep = (IPEndPoint)clientSock.RemoteEndPoint!;   // getpeername() 역할

                // [세마포어] 빈 슬롯이 없으면 기다리지 않고(0ms) 바로 접속 거부
                if (!slots.Wait(0))
                {
                    Log(ConsoleColor.DarkYellow, $"[접속 거부] {ep.Address}:{ep.Port} - 최대 접속자 수 초과");
                    try { PacketIO.Send(clientSock, PacketType.NickFail, $"서버가 가득 찼습니다 (최대 {MaxClients}명)."); }
                    catch { }
                    clientSock.Close();
                    continue;
                }

                // [11회차 소켓 옵션]
                clientSock.NoDelay = true;                                   // TCP_NODELAY : 짧은 채팅 메시지를 지연 없이 전송
                clientSock.SetSocketOption(SocketOptionLevel.Socket,
                                           SocketOptionName.KeepAlive, true); // SO_KEEPALIVE : 비정상 끊김 감지
                clientSock.SendTimeout = 3000;                               // SO_SNDTIMEO : 느린 클라이언트 때문에 송신 스레드가 멈추지 않게

                Log(ConsoleColor.Green, $"[TCP 서버] 클라이언트 접속: IP 주소={ep.Address}, 포트 번호={ep.Port}");

                var info = new ClientInfo { Sock = clientSock, EndPoint = ep, JoinTime = DateTime.Now };
                // ③ 클라이언트 전용 스레드 생성 (6회차 스레드 생성 / 9회차 멀티스레드 서버)
                new Thread(() => ClientThread(info)) { IsBackground = true, Name = $"Client {ep}" }.Start();
            }
        }

        // ------------------------------------------------------------------
        // ③ 클라이언트 스레드 : 한 클라이언트의 recv() 를 전담
        // ------------------------------------------------------------------
        static void ClientThread(ClientInfo me)
        {
            bool registered = false;
            try
            {
                // ---- 1단계 : 닉네임 등록 ----
                while (!registered)
                {
                    Packet? pkt = PacketIO.Receive(me.Sock);
                    if (pkt == null) return;                         // 등록 전에 연결 종료
                    if (pkt.Value.Type != PacketType.Nick) continue;

                    string nick = pkt.Value.Text.Trim();
                    string? error = TryRegister(me, nick);
                    if (error != null)
                    {
                        // 아직 목록에 없으므로 이 스레드가 직접 응답 (송신 스레드와 겹치지 않음)
                        PacketIO.Send(me.Sock, PacketType.NickFail, error);
                        continue;
                    }
                    registered = true;
                    // 목록에 들어간 순간부터 송신 스레드도 이 소켓에 send() 할 수 있으므로,
                    // 직접 보내지 않고 송신 큐를 거친다 (한 소켓에 send() 하는 스레드는 항상 하나)
                    Enqueue(new SendJob(me, null, PacketType.NickOk, nick));
                }

                Log(ConsoleColor.Green, $"[입장] {me.Nick} ({me.EndPoint.Address}:{me.EndPoint.Port})  현재 {CountClients()}명");
                Enqueue(new SendJob(me, null, PacketType.System,
                        $"'{me.Nick}'님, 환영합니다! 현재 {CountClients()}명 접속 중. 도움말은 /help"));
                Enqueue(new SendJob(null, me, PacketType.System, $"{me.Nick}님이 입장했습니다."));

                // ---- 2단계 : 채팅 처리 루프 ----
                while (true)
                {
                    Packet? pkt = PacketIO.Receive(me.Sock);
                    if (pkt == null) break;                           // recv() == 0 : 정상 종료
                    var (type, text) = (pkt.Value.Type, pkt.Value.Text);

                    switch (type)
                    {
                        case PacketType.Chat:
                            if (string.IsNullOrWhiteSpace(text)) break;
                            Interlocked.Increment(ref totalMessages);    // 원자적 증가
                            Log(ConsoleColor.Gray, $"[{Now()}] {me.Nick}: {text}");
                            Enqueue(new SendJob(null, null, PacketType.Chat, $"[{Now()}] {me.Nick}: {text}"));
                            break;

                        case PacketType.Whisper:
                            HandleWhisper(me, text);
                            break;

                        case PacketType.List:
                            Enqueue(new SendJob(me, null, PacketType.List, MakeUserList(detail: false)));
                            break;

                        case PacketType.Quit:
                            return;   // finally 에서 정리
                    }
                }
            }
            catch (SocketException) { /* 강제 종료(RST), Keep-Alive 실패 등 */ }
            catch (ObjectDisposedException) { }
            catch (Exception e)
            {
                Log(ConsoleColor.Red, $"[오류] {me.EndPoint}: {e.Message}");
            }
            finally
            {
                // 어떤 경우든 반드시 실행 : 목록 제거 -> 소켓 닫기 -> 세마포어 반환
                bool removed;
                lock (clientsLock) { removed = clients.Remove(me); }

                try { me.Sock.Shutdown(SocketShutdown.Both); } catch { }
                me.Sock.Close();                                      // closesocket()
                slots.Release();

                if (removed)
                {
                    Log(ConsoleColor.DarkGreen, $"[퇴장] {me.Nick} ({me.EndPoint.Address}:{me.EndPoint.Port})  현재 {CountClients()}명");
                    Enqueue(new SendJob(null, null, PacketType.System, $"{me.Nick}님이 퇴장했습니다."));
                }
                else
                {
                    Log(ConsoleColor.DarkGreen, $"[TCP 서버] 클라이언트 종료: IP 주소={me.EndPoint.Address}, 포트 번호={me.EndPoint.Port}");
                }
            }
        }

        // 닉네임 검사 + 등록. "중복 검사"와 "추가"를 하나의 임계 영역 안에서 처리해야
        // 두 스레드가 같은 닉네임을 동시에 등록하는 경쟁 상태(race condition)를 막을 수 있다.
        static string? TryRegister(ClientInfo me, string nick)
        {
            if (nick.Length == 0) return "닉네임을 입력하세요.";
            if (nick.Length > MaxNickLength) return $"닉네임은 {MaxNickLength}자 이하로 입력하세요.";
            if (nick.Any(char.IsWhiteSpace) || nick.StartsWith("/")) return "닉네임에 공백이나 '/'로 시작하는 이름은 쓸 수 없습니다.";

            lock (clientsLock)
            {
                if (clients.Any(c => c.Nick.Equals(nick, StringComparison.OrdinalIgnoreCase)))
                    return $"'{nick}'은(는) 이미 사용 중인 닉네임입니다.";
                me.Nick = nick;
                clients.Add(me);
            }
            return null;
        }

        static void HandleWhisper(ClientInfo me, string text)
        {
            // 형식 : "받는사람\n내용"
            int sep = text.IndexOf('\n');
            if (sep <= 0 || sep == text.Length - 1)
            {
                Enqueue(new SendJob(me, null, PacketType.System, "사용법: /w 닉네임 내용"));
                return;
            }
            string targetNick = text[..sep];
            string msg = text[(sep + 1)..];

            ClientInfo? target;
            lock (clientsLock)
            {
                target = clients.FirstOrDefault(c => c.Nick.Equals(targetNick, StringComparison.OrdinalIgnoreCase));
            }

            if (target == null)
            {
                Enqueue(new SendJob(me, null, PacketType.System, $"'{targetNick}'님은 접속 중이 아닙니다."));
                return;
            }
            Interlocked.Increment(ref totalMessages);
            Log(ConsoleColor.Magenta, $"[{Now()}] (귓속말) {me.Nick} -> {target.Nick}: {msg}");
            Enqueue(new SendJob(target, null, PacketType.Whisper, $"[{Now()}] {me.Nick}님의 귓속말: {msg}"));
            if (target != me)
                Enqueue(new SendJob(me, null, PacketType.Whisper, $"[{Now()}] {target.Nick}님에게 귓속말: {msg}"));
        }

        // ------------------------------------------------------------------
        // 송신 큐 (생산자-소비자 패턴)
        // ------------------------------------------------------------------
        // 생산자 : 여러 클라이언트 스레드가 호출
        static void Enqueue(SendJob job)
        {
            lock (queueLock)              // 임계 영역 진입 (EnterCriticalSection)
            {
                sendQueue.Enqueue(job);
            }                             // 임계 영역 탈출 (LeaveCriticalSection)
            queueEvent.Set();             // 이벤트를 신호 상태로 -> 송신 스레드를 깨움 (SetEvent)
        }

        // ④ 소비자 : 송신 스레드 하나만 send() 를 호출한다.
        //  => 여러 스레드가 같은 소켓에 동시에 send() 해서 패킷이 섞이는 문제를 원천적으로 방지
        static void SenderLoop()
        {
            WaitHandle[] handles = { queueEvent, shutdownEvent };
            while (true)
            {
                // WaitForMultipleObjects() 역할 : 메시지 도착 또는 서버 종료까지 대기 (CPU 사용 0)
                int signaled = WaitHandle.WaitAny(handles);

                // 큐에 쌓인 작업을 임계 영역 안에서 한꺼번에 꺼내고, 실제 send()는 밖에서 수행
                // => 락을 잡고 있는 시간을 최소화 (다른 스레드의 대기 시간 감소)
                SendJob[] jobs;
                lock (queueLock)
                {
                    jobs = sendQueue.ToArray();
                    sendQueue.Clear();
                }

                foreach (var job in jobs)
                {
                    if (job.Target != null)
                    {
                        TrySend(job.Target, job.Type, job.Text);
                    }
                    else
                    {
                        // 목록의 "복사본(스냅샷)"을 만들어서 락 밖에서 전송
                        ClientInfo[] snapshot;
                        lock (clientsLock) { snapshot = clients.ToArray(); }
                        foreach (var c in snapshot)
                            if (c != job.Except) TrySend(c, job.Type, job.Text);
                    }
                }

                if (signaled == 1) break;     // shutdownEvent : 남은 메시지까지 보낸 뒤 종료
            }
        }

        static void TrySend(ClientInfo c, PacketType type, string text)
        {
            try { PacketIO.Send(c.Sock, type, text); }
            catch (Exception) { /* 끊긴 클라이언트는 해당 클라이언트 스레드가 정리 */ }
        }

        // ------------------------------------------------------------------
        // 서버 종료
        // ------------------------------------------------------------------
        static void Shutdown()
        {
            Log(ConsoleColor.Cyan, "[서버 종료 중...]");
            Enqueue(new SendJob(null, null, PacketType.System, "[공지] 서버가 종료됩니다."));
            shutdownEvent.Set();                // 수동 리셋 이벤트 : 대기 중인 모든 스레드에 종료 알림
            Thread.Sleep(500);                  // 송신 스레드가 마지막 공지를 보낼 시간
            listenSock.Close();                 // accept() 대기 중인 스레드를 깨움

            ClientInfo[] snapshot;
            lock (clientsLock) { snapshot = clients.ToArray(); }
            foreach (var c in snapshot)
            {
                try { c.Sock.Shutdown(SocketShutdown.Both); } catch { }
                c.Sock.Close();
            }
            Log(ConsoleColor.Cyan, $"[서버 종료] 처리한 채팅 메시지 수: {Volatile.Read(ref totalMessages)}");
        }

        // ------------------------------------------------------------------
        // 보조 함수
        // ------------------------------------------------------------------
        static int CountClients()
        {
            lock (clientsLock) { return clients.Count; }
        }

        static string MakeUserList(bool detail)
        {
            ClientInfo[] snapshot;
            lock (clientsLock) { snapshot = clients.ToArray(); }

            var sb = new StringBuilder();
            sb.Append($"── 접속자 {snapshot.Length}/{MaxClients}명 ──");
            foreach (var c in snapshot)
            {
                sb.Append($"\n  · {c.Nick}");
                if (detail) sb.Append($"  ({c.EndPoint.Address}:{c.EndPoint.Port}, {c.JoinTime:HH:mm:ss} 입장)");
            }
            if (detail) sb.Append($"\n  누적 채팅 메시지: {Volatile.Read(ref totalMessages)}");
            return sb.ToString();
        }

        static string Now() => DateTime.Now.ToString("HH:mm:ss");

        static void Log(ConsoleColor color, string msg)
        {
            lock (consoleLock)
            {
                Console.ForegroundColor = color;
                Console.WriteLine(msg);
                Console.ResetColor();
            }
        }
    }
}
