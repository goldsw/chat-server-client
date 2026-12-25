// ============================================================================
//  Protocol.cs  -  서버/클라이언트 공용 패킷 송수신 코드
//  게임네트워크기초 기말 과제 : 멀티스레드 TCP 채팅 프로그램
// ----------------------------------------------------------------------------
//  [수업 내용 적용]
//  - 10회차 "TCP와 UDP의 비교" : TCP는 바이트 스트림 서비스이므로 "데이터 경계"를
//    구분하지 않는다. 따라서 응용 프로그램이 직접 경계를 만들어야 한다.
//    => [길이 4바이트][종류 1바이트][본문 N바이트] 형태의 "고정 길이 헤더 + 가변 길이
//       데이터" 방식으로 메시지 경계를 구분한다.
//  - 4회차 "바이트 정렬" : 길이 값은 htonl()/ntohl()과 같은 역할을 하는
//    IPAddress.HostToNetworkOrder()/NetworkToHostOrder()로 네트워크 바이트
//    정렬(빅 엔디언)로 변환해서 주고받는다.
//  - 5회차 "recv() 함수" : recv()는 요청한 크기보다 적게 받고 리턴할 수 있고,
//    상대가 정상 종료하면 0을 리턴한다. => 원하는 크기를 다 받을 때까지 반복하는
//    RecvAll() (교재의 recvn() 과 같은 역할)을 직접 구현하였다.
// ============================================================================
using System;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace FinalChat
{
    // 패킷 종류 (헤더의 1바이트)
    public enum PacketType : byte
    {
        Nick = 1,      // C->S : 닉네임 등록 요청
        NickOk = 2,    // S->C : 닉네임 등록 성공
        NickFail = 3,  // S->C : 닉네임 등록 실패 (사유 포함)
        Chat = 4,      // C->S : 전체 채팅 / S->C : 전체 채팅 전달
        Whisper = 5,   // C->S : 귓속말 ("대상\n내용") / S->C : 귓속말 전달
        System = 6,    // S->C : 입장/퇴장/공지 등 시스템 메시지
        List = 7,      // C->S : 접속자 목록 요청 / S->C : 목록 응답
        Quit = 8,      // C->S : 정상 종료 알림
    }

    public readonly struct Packet
    {
        public readonly PacketType Type;
        public readonly string Text;
        public Packet(PacketType type, string text) { Type = type; Text = text; }
    }

    public static class PacketIO
    {
        public const int Port = 9000;            // 수업 예제와 같은 포트 번호
        public const int HeaderSize = 5;         // 길이(4) + 종류(1)
        public const int MaxBodySize = 4096;     // 비정상 패킷 방어용 최대 본문 크기

        // UTF-8 : 한글 채팅을 위해 문자열 <-> 바이트 변환 규칙을 서버/클라이언트가 통일
        private static readonly Encoding Utf8 = new UTF8Encoding(false);

        // 패킷 하나를 보낸다. 헤더와 본문을 한 버퍼로 합쳐서 한 번에 보낸다.
        public static void Send(Socket sock, PacketType type, string text)
        {
            byte[] body = Utf8.GetBytes(text ?? "");
            if (body.Length > MaxBodySize)
                throw new ArgumentException($"메시지가 너무 깁니다 (최대 {MaxBodySize}바이트)");

            byte[] buf = new byte[HeaderSize + body.Length];
            // 길이는 네트워크 바이트 정렬(빅 엔디언)로 변환 (htonl 역할)
            int netLen = IPAddress.HostToNetworkOrder(body.Length);
            BitConverter.GetBytes(netLen).CopyTo(buf, 0);
            buf[4] = (byte)type;
            body.CopyTo(buf, HeaderSize);

            // send()는 송신 버퍼에 복사한 만큼만 리턴할 수 있으므로 전부 보낼 때까지 반복
            int sent = 0;
            while (sent < buf.Length)
                sent += sock.Send(buf, sent, buf.Length - sent, SocketFlags.None);
        }

        // 패킷 하나를 받는다. 상대가 정상 종료(recv()==0)하면 null을 리턴한다.
        public static Packet? Receive(Socket sock)
        {
            byte[] header = new byte[HeaderSize];
            if (!RecvAll(sock, header, HeaderSize)) return null;

            int len = IPAddress.NetworkToHostOrder(BitConverter.ToInt32(header, 0)); // ntohl 역할
            if (len < 0 || len > MaxBodySize)
                throw new InvalidOperationException($"잘못된 패킷 길이: {len}");

            byte[] body = new byte[len];
            if (len > 0 && !RecvAll(sock, body, len)) return null;

            return new Packet((PacketType)header[4], Utf8.GetString(body));
        }

        // 교재의 recvn() 과 같은 역할 : size 바이트를 모두 받을 때까지 recv()를 반복
        private static bool RecvAll(Socket sock, byte[] buf, int size)
        {
            int received = 0;
            while (received < size)
            {
                int n = sock.Receive(buf, received, size - received, SocketFlags.None);
                if (n == 0) return false;   // 상대가 연결을 정상 종료함
                received += n;
            }
            return true;
        }
    }
}
