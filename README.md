# chat-server-client

C#(.NET 8) 소켓으로 만든 멀티스레드 TCP 채팅 서버와 클라이언트입니다. 게임네트워크기초 기말 과제로 만들었습니다.

## 기능

- 전체 채팅, 귓속말(`/w 닉네임 내용`), 접속자 목록(`/list`), 종료(`/quit`)
- 서버 공지, 중복 닉네임 거부, 동시 접속 10명 제한

## 구조

```mermaid
flowchart LR
    C["클라이언트 N개"] -->|접속| A["Accept 스레드"]
    A -->|클라이언트마다 생성| T["클라이언트 스레드 (recv 전담)"]
    T -->|Enqueue| Q["송신 큐"]
    M["주 스레드 (서버 명령)"] -->|공지| Q
    Q --> S["송신 스레드 (send 전담)"]
    S -->|브로드캐스트 / 귓속말| C
```

패킷 형식은 `[길이 4바이트, 빅 엔디언][종류 1바이트][UTF-8 본문]`입니다.

| 파일 | 역할 |
|---|---|
| `src/Protocol.cs` | 공용 패킷 송수신 |
| `src/ChatServer.cs` | 서버 |
| `src/ChatClient.cs` | 클라이언트 |
| `tests/chat_test.py` | 서버와 여러 클라이언트를 띄워 보는 동작 확인 스크립트 |

## 실행

Windows와 .NET 8 SDK가 필요합니다.

```powershell
dotnet run --project Server
dotnet run --project Client -- 127.0.0.1 9000 닉네임
```

동작 확인:

```powershell
dotnet build Server -c Release -o publish
dotnet build Client -c Release -o publish
python tests/chat_test.py publish logs.json
```
