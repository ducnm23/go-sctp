package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/pion/sctp"
)

func main() {
	log.Println("[CLIENT] Khởi động SCTP Client")
	serverAddr, err := net.ResolveUDPAddr("udp", "127.0.0.1:5678")
	if err != nil {
		log.Fatalf("[CLIENT] Lỗi resolve địa chỉ Server: %v", err)
	}

	udpConn, err := net.DialUDP("udp", nil, serverAddr)
	if err != nil {
		log.Fatalf("[CLIENT] Lỗi kết nối UDP tới Server: %v", err)
	}
	defer udpConn.Close()

	log.Printf("[CLIENT] Đã kết nối UDP thô tới %s", serverAddr.String())
	config := sctp.Config{
		NetConn:              udpConn,
		MaxReceiveBufferSize: 0,
		MaxMessageSize:       0,
	}

	association, err := sctp.ClientWithOptions(config)
	if err != nil {
		log.Fatalf("[CLIENT] Lỗi khởi tạo SCTP Client Association: %v", err)
	}
	defer association.Close()
	log.Println("[CLIENT] SCTP Association đã được thiết lập thành công")

	const streamID = 10

	const ppid sctp.PayloadProtocolIdentifier = 53

	log.Printf("[CLIENT] Đang mở SCTP Stream với Stream ID = %d", streamID)

	stream, err := association.OpenStream(streamID, ppid)
	if err != nil {
		log.Fatalf("[CLIENT] Lỗi mở Stream: %v", err)
	}
	log.Printf("[CLIENT] SCTP Stream ID %d đã được mở thành công", stream.StreamIdentifier())

	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)

	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("\n[CLIENT] Nhận tín hiệu tắt, đang dọn dẹp")
		cancel()
		stream.Close()
	}()

	log.Println("[CLIENT] Nhập tin nhắn và nhấn Enter để gửi. Nhập 'exit' hoặc bấm Ctrl+C để thoát")

	scanner := bufio.NewScanner(os.Stdin)
	readBuf := make([]byte, 1024)

	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}

		msg := scanner.Text()

		if msg == "exit" {
			break
		}

		if msg == "" {
			continue
		}

		log.Printf("[CLIENT] Đang gửi: %q", msg)

		_, err := stream.WriteSCTP([]byte(msg), ppid)
		if err != nil {
			log.Printf("[CLIENT] Lỗi gửi dữ liệu: %v", err)
			break
		}

		n, serverPPID, err := stream.ReadSCTP(readBuf)
		if err != nil {
			log.Printf("[CLIENT] Lỗi nhận phản hồi: %v", err)
			break
		}

		reply := string(readBuf[:n])
		log.Printf("[CLIENT] Nhận phản hồi từ Server: %q (PPID: %d)", reply, serverPPID)
	}

	log.Println("[CLIENT] Đã đóng kết nối")
}
