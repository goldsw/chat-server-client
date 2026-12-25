// ============================================================================
//  ChatClient.cs  -  멀티스레드 TCP 채팅 클라이언트
//  게임네트워크기초 기말 과제 : 멀티스레드 TCP 채팅 프로그램
// ----------------------------------------------------------------------------
//  [프로그램 구조 - 스레드 구성]
//   ① 주 스레드     : 키보드 입력(Console.ReadLine) -> send()
//   ② 수신 스레드   : recv() -> 화면 출력
//
//  [수업 내용 적용]
//  - 7회차 "기존 TCP 서버-클라이언트의 문제점 - 교착 상태"
//      입력 -> send() -> recv() 순서로만 동작하면, 내가 입력하는 동안은 다른 사람의 채팅을
//      받을 수 없고, 서버와 클라이언트가 동시에 recv() 하면 둘 다 멈춘다.
//      => 송신(주 스레드)과 수신(수신 스레드)을 분리하여 교착 상태 없이 동시에 송수신
//  - 5회차 : socket() -> connect() -> send()/recv() -> closesocket()
//  - 9회차 스레드 동기화
//      · 임계 영역 : lock(consoleLock) - 두 스레드가 콘솔(공유 자원)에 동시에 출력하며
//                    글자색이 섞이는 문제 방지
//      · 이벤트    : ManualResetEvent disconnected - 수신 스레드가 "연결 끊김"을 주 스레드에 알림
//  - 11회차 소켓 옵션 : TCP_NODELAY
// ============================================================================
using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;

namespace FinalChat
{
    static class ChatClient
    {
        static Socket sock = null!;
        static string myNick = "";

        // [임계 영역] 콘솔 출력 동기화
        static readonly object consoleLock = new();
        // [수동 리셋 이벤트] 서버와의 연결이 끊겼음을 알리는 신호
        static readonly ManualResetEvent disconnected = new(false);
        // 내가 /quit 으로 끝내는 중인지 (수신 스레드가 "연결 끊김" 메시지를 띄우지 않도록)
        static volatile bool quitting = false;

        static void Main(string[] args)
        {
            Console.Title = "Final Chat Client";
            Print(ConsoleColor.Cyan, "==============================================");
            Print(ConsoleColor.Cyan, "        멀티스레드 TCP 채팅 클라이언트");
            Print(ConsoleColor.Cyan, "==============================================");

            // 실행 인자 : [서버IP] [포트] [닉네임]  (없으면 입력 받음)
            string ip = args.Length > 0 ? args[0] : Ask("서버 IP (엔터=127.0.0.1): ", "127.0.0.1");
            int port = args.Length > 1 && int.TryParse(args[1], out int p) ? p : PacketIO.Port;

            // ---- socket() + connect() ----
            sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            sock.NoDelay = true;   // [11회차 TCP_NODELAY] Nagle 알고리즘 끔 : 짧은 채팅을 즉시 전송
            try
            {
                sock.Connect(IPAddress.Parse(ip), port);
            }
            catch (Exception e) when (e is SocketException || e is FormatException)
            {
                Print(ConsoleColor.Red, $"[오류] 서버({ip}:{port})에 접속할 수 없습니다: {e.Message}");
                Pause();
                return;
            }
            var local = (IPEndPoint)sock.LocalEndPoint!;   // 운영체제가 자동으로 정한 지역 포트
            Print(ConsoleColor.Green, $"[접속 성공] 서버 {ip}:{port}  (내 지역 포트 {local.Port})");

            // ---- 닉네임 등록 (수신 스레드 시작 전, 주 스레드에서 동기식으로 처리) ----
            string? argNick = args.Length > 2 ? args[2] : null;
            if (!RegisterNick(argNick))
            {
                sock.Close();
                Pause();
                return;
            }

            // ---- ② 수신 스레드 시작 ----
            new Thread(ReceiveLoop) { IsBackground = true, Name = "Receive" }.Start();

            // ---- ① 주 스레드 : 입력 -> 송신 ----
            SendLoop();

            // ---- 종료 : closesocket() ----
            try { sock.Shutdown(SocketShutdown.Both); } catch { }
            sock.Close();
            Print(ConsoleColor.Cyan, "[채팅 종료]");
        }

        static bool RegisterNick(string? nick)
        {
            while (true)
            {
                nick ??= Ask("닉네임: ", "");
                try
                {
                    PacketIO.Send(sock, PacketType.Nick, nick);
                    // 응답(NickOk/NickFail)을 받을 때까지 대기. 그 사이 도착한 다른 메시지도 출력
                    while (true)
                    {
                        Packet? pkt = PacketIO.Receive(sock);
                        if (pkt == null) { Print(ConsoleColor.Red, "[서버가 연결을 종료했습니다]"); return false; }
                        if (pkt.Value.Type == PacketType.NickOk)
                        {
                            myNick = pkt.Value.Text;
                            Console.Title = $"Final Chat Client - {myNick}";
                            return true;
                        }
                        if (pkt.Value.Type == PacketType.NickFail)
                        {
                            Print(ConsoleColor.Red, $"[등록 실패] {pkt.Value.Text}");
                            if (pkt.Value.Text.StartsWith("서버가 가득")) return false;
                            break;   // 닉네임 다시 입력
                        }
                        Show(pkt.Value);
                    }
                }
                catch (SocketException e)
                {
                    Print(ConsoleColor.Red, $"[오류] {e.Message}");
                    return false;
                }
                nick = null;
                if (Console.IsInputRedirected && Console.In.Peek() < 0) return false;
            }
        }

        // ------------------------------------------------------------------
        // ① 주 스레드 : 입력 처리
        // ------------------------------------------------------------------
        static void SendLoop()
        {
            ShowHelp();
            while (!disconnected.WaitOne(0))
            {
                string? line = Console.ReadLine();
                if (line == null) { quitting = true; SafeSend(PacketType.Quit, ""); break; }   // 입력 끝(Ctrl+Z)
                if (disconnected.WaitOne(0)) break;   // 입력하는 사이 연결이 끊김

                EraseInputLine();   // 내가 친 줄은 지우고, 서버가 돌려준 메시지로 다시 표시
                line = line.Trim();
                if (line.Length == 0) continue;

                if (line.StartsWith("/"))
                {
                    string[] parts = line.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
                    switch (parts[0].ToLower())
                    {
                        case "/quit":
                        case "/q":
                            quitting = true;
                            SafeSend(PacketType.Quit, "");
                            return;
                        case "/list":
                            SafeSend(PacketType.List, "");
                            break;
                        case "/w":
                            if (parts.Length < 3) Print(ConsoleColor.DarkYellow, "사용법: /w 닉네임 내용");
                            else SafeSend(PacketType.Whisper, parts[1] + "\n" + parts[2]);
                            break;
                        case "/help":
                            ShowHelp();
                            break;
                        default:
                            Print(ConsoleColor.DarkYellow, $"알 수 없는 명령: {parts[0]}  (/help 참고)");
                            break;
                    }
                }
                else
                {
                    SafeSend(PacketType.Chat, line);
                }
            }
        }

        static void SafeSend(PacketType type, string text)
        {
            // 클라이언트는 주 스레드만 send() 하므로 송신용 락은 필요 없다
            try { PacketIO.Send(sock, type, text); }
            catch (ArgumentException e) { Print(ConsoleColor.DarkYellow, e.Message); }
            catch (Exception) { disconnected.Set(); }
        }

        // ------------------------------------------------------------------
        // ② 수신 스레드 : recv() 전담
        // ------------------------------------------------------------------
        static void ReceiveLoop()
        {
            try
            {
                while (true)
                {
                    Packet? pkt = PacketIO.Receive(sock);
                    if (pkt == null) break;           // 서버가 연결을 정상 종료
                    Show(pkt.Value);
                }
            }
            catch (SocketException) { }
            catch (ObjectDisposedException) { }
            catch (InvalidOperationException e) { Print(ConsoleColor.Red, $"[오류] {e.Message}"); }

            disconnected.Set();
            if (quitting) return;   // 내가 /quit 으로 끝낸 경우   // 이벤트 신호 -> 주 스레드에 연결 끊김 알림
            Print(ConsoleColor.Red, "[서버와의 연결이 끊어졌습니다. 엔터를 누르면 종료합니다]");
        }

        static void Show(Packet pkt)
        {
            switch (pkt.Type)
            {
                case PacketType.Chat:
                    // 내가 보낸 메시지는 다른 색으로 구분
                    bool mine = pkt.Text.Contains($"] {myNick}: ");
                    Print(mine ? ConsoleColor.White : ConsoleColor.Gray, pkt.Text);
                    break;
                case PacketType.Whisper: Print(ConsoleColor.Magenta, pkt.Text); break;
                case PacketType.System: Print(ConsoleColor.Yellow, "* " + pkt.Text); break;
                case PacketType.List: Print(ConsoleColor.Cyan, pkt.Text); break;
                default: Print(ConsoleColor.DarkGray, pkt.Text); break;
            }
        }

        // ------------------------------------------------------------------
        // 콘솔 보조 함수
        // ------------------------------------------------------------------
        static void ShowHelp()
        {
            Print(ConsoleColor.DarkCyan,
                "명령어:  일반 입력 = 전체 채팅  |  /w 닉네임 내용 = 귓속말  |  /list = 접속자 목록  |  /quit = 종료");
        }

        static void Print(ConsoleColor color, string msg)
        {
            lock (consoleLock)   // 임계 영역 : 색 변경 + 출력 + 색 복원을 한 덩어리로
            {
                Console.ForegroundColor = color;
                Console.WriteLine(msg);
                Console.ResetColor();
            }
        }

        static string Ask(string prompt, string defaultValue)
        {
            lock (consoleLock) { Console.Write(prompt); }
            string? s = Console.ReadLine()?.Trim();
            return string.IsNullOrEmpty(s) ? defaultValue : s;
        }

        static void EraseInputLine()
        {
            if (Console.IsInputRedirected || Console.IsOutputRedirected) return;
            lock (consoleLock)
            {
                try
                {
                    int row = Console.CursorTop - 1;
                    if (row < 0) return;
                    Console.SetCursorPosition(0, row);
                    Console.Write(new string(' ', Console.WindowWidth - 1));
                    Console.SetCursorPosition(0, row);
                }
                catch { }
            }
        }

        static void Pause()
        {
            if (Console.IsInputRedirected) return;
            Print(ConsoleColor.DarkGray, "엔터를 누르면 종료합니다.");
            Console.ReadLine();
        }
    }
}
