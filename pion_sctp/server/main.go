package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pion/sctp"
)

type BufferedUDPConn struct {
	*net.UDPConn
	rAddr       *net.UDPAddr
	firstPacket []byte
	readFirst   bool
}

func (c *BufferedUDPConn) Read(b []byte) (int, error) {

	if !c.readFirst && len(c.firstPacket) > 0 {
		c.readFirst = true
		n := copy(b, c.firstPacket)
		return n, nil
	}

	for {
		n, addr, err := c.ReadFromUDP(b)
		if err != nil {
			return 0, err
		}
		if addr.String() == c.rAddr.String() {
			return n, nil
		}
	}
}

func (c *BufferedUDPConn) Write(b []byte) (int, error) {
	return c.WriteToUDP(b, c.rAddr)
}

func main() {
	log.Println("[SERVER] Khởi động SCTP Server trên cổng UDP 5678")

	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	addr, err := net.ResolveUDPAddr("udp", "127.0.0.1:5678")
	if err != nil {
		log.Fatalf("[SERVER] Lỗi resolve địa chỉ UDP: %v", err)
	}

	udpListener, err := net.ListenUDP("udp", addr)
	if err != nil {
		log.Fatalf("[SERVER] Lỗi lắng nghe UDP: %v", err)
	}
	defer udpListener.Close()

	buf := make([]byte, 2048)
	log.Println("[SERVER] Đang chờ gói tin đầu tiên từ Client để tạo kết nối")

	n, rAddr, err := udpListener.ReadFromUDP(buf)
	if err != nil {
		log.Fatalf("[SERVER] Lỗi đọc gói tin đầu tiên: %v", err)
	}
	log.Printf("[SERVER] Phát hiện Client từ địa chỉ: %s", rAddr.String())

	firstPacket := make([]byte, n)
	copy(firstPacket, buf[:n])

	conn := &BufferedUDPConn{
		UDPConn:     udpListener,
		rAddr:       rAddr,
		firstPacket: firstPacket,
	}

	log.Println("[SERVER] Đang thiết lập SCTP Association")
	config := sctp.Config{
		NetConn:              conn,
		MaxReceiveBufferSize: 0,
		MaxMessageSize:       0,
	}

	association, err := sctp.ServerWithOptions(config)
	if err != nil {
		log.Fatalf("[SERVER] Lỗi khởi tạo SCTP Server Association: %v", err)
	}
	defer association.Close()
	log.Println("[SERVER] SCTP Association đã được thiết lập thành công")

	log.Println("[SERVER] Đang chờ Client mở SCTP Stream")
	stream, err := association.AcceptStream()
	if err != nil {
		log.Fatalf("[SERVER] Lỗi Accept Stream: %v", err)
	}
	log.Printf("[SERVER] Đã kết nối thành công với Stream ID: %d", stream.StreamIdentifier())

	go func() {
		<-sigChan
		log.Println("[SERVER] Nhận tín hiệu tắt, đang dọn dẹp")
		cancel()
		stream.Close()
	}()

	readBuf := make([]byte, 1024)
	for {
		n, ppid, err := stream.ReadSCTP(readBuf)
		if err != nil {
			log.Printf("[SERVER] Lỗi hoặc Client đã đóng kết nối: %v", err)
			break
		}

		message := string(readBuf[:n])
		log.Printf("[SERVER] Nhận tin nhắn: %q (Stream ID: %d, PPID: %d)",
			message, stream.StreamIdentifier(), ppid)
		reply := fmt.Sprintf("Server đã nhận: '%s' lúc %s", message, time.Now().Format("15:04:05"))

		_, err = stream.WriteSCTP([]byte(reply), ppid)
		if err != nil {
			log.Printf("[SERVER] Lỗi gửi phản hồi: %v", err)
			break
		}
		log.Printf("[SERVER] Đã phản hồi: %q", reply)
	}

	log.Println("[SERVER] Đã tắt server")
}
