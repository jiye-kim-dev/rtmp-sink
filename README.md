# rtmp-sink
rtmp 연결 테스트용 서버 : 받기만 하고 버림

---



### sink (dev 노드용 리눅스 바이너리)
GOOS=linux GOARCH=amd64 go build -o loadtest-sink-linux ./cmd/loadtest-sink
./loadtest-sink-linux -addr :19351

### 사용전, forwarder 쪽 환경변수 변경 요망
WOWZA_HOST=<sink 주소>:19351