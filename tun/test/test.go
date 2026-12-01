//go:build linux || windows

/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"time"

	"core/jetty_nat" // 换成你的 IPPool 包路径
	"core/tun"
	"core/tun/tunnel"

	"github.com/quic-go/quic-go"
)

var (
	mode    = flag.String("mode", "server", "server | client")
	addr    = flag.String("addr", "0.0.0.0:4433", "监听地址 / 连接地址")
	tunName = flag.String("tun", "jetty0", "TUN 设备名")
	cidr    = flag.String("cidr", "10.0.0.0/24", "虚拟网段")
	gateway = flag.String("gateway", "10.0.0.1", "服务端虚拟 IP（仅 server 用）")
)

var quicConf = &quic.Config{
	// 每 15 秒发一个 PING 帧，保持 NAT 映射和连接活跃
	KeepAlivePeriod: 15 * time.Second,
	// 空闲 5 分钟无任何包才断开（默认 30 秒太短）
	MaxIdleTimeout: 5 * time.Minute,
	// 让 stream 缓冲窗口更大一点，提高吞吐
	MaxStreamReceiveWindow:     6 * 1024 * 1024,
	MaxConnectionReceiveWindow: 12 * 1024 * 1024,
}

func main() {
	flag.Parse()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var err error
	switch *mode {
	case "server":
		err = runServer(ctx)
	case "client":
		err = runClient(ctx)
	default:
		log.Fatalf("未知模式: %s", *mode)
	}
	if err != nil {
		log.Fatalf("退出: %v", err)
	}
}

// ============ 服务端 ============

func runServer(ctx context.Context) error {
	// 1. 创建 IP 池
	pool, err := JettyNat.NewIPPool(*cidr, *gateway)
	if err != nil {
		return fmt.Errorf("创建 IP 池失败: %w", err)
	}

	// 2. 创建服务端自己的 TUN（IP = gateway）
	dev, err := tun.OpenTun(ctx, *tunName, *gateway, *cidr)
	if err != nil {
		return fmt.Errorf("创建 TUN 失败: %w", err)
	}
	defer dev.Close()

	// 3. QUIC 监听
	listener, err := quic.ListenAddr(*addr, generateTLSConfig(), quicConf)
	if err != nil {
		return fmt.Errorf("QUIC 监听失败: %w", err)
	}
	defer listener.Close()

	log.Printf("服务端已启动: 监听 %s, 虚拟网卡 %s (%s)", *addr, dev.Name(), *gateway)
	log.Printf("等待客户端连接...")

	// 4. 只接受一个客户端（单客户端版）
	conn, err := listener.Accept(ctx)
	if err != nil {
		return fmt.Errorf("接受连接失败: %w", err)
	}
	clientID := conn.RemoteAddr().String()
	log.Printf("客户端已连接: %s", clientID)

	// 5. 分配 IP
	ip, err := pool.Acquire(clientID)
	if err != nil {
		conn.CloseWithError(1, err.Error())
		return fmt.Errorf("分配 IP 失败: %w", err)
	}
	defer pool.Release(clientID)
	log.Printf("已为 %s 分配虚拟 IP: %s", clientID, ip)

	// 6. 控制流：把分配的 IP 发给客户端
	ctrl, err := conn.AcceptStream(ctx)
	if err != nil {
		return fmt.Errorf("接受控制流失败: %w", err)
	}
	// ★ 关键：先读掉客户端发来的握手字节
	handshake := make([]byte, 1)
	if _, err := io.ReadFull(ctrl, handshake); err != nil {
		return fmt.Errorf("读取控制握手失败: %w", err)
	}

	if _, err := ctrl.Write([]byte(ip.String())); err != nil {
		return fmt.Errorf("发送 IP 失败: %w", err)
	}
	//ctrl.Close()

	// 7. 数据流：接入 Pipe
	data, err := conn.AcceptStream(ctx)
	if err != nil {
		return fmt.Errorf("接受数据流失败: %w", err)
	}
	// ★ 读掉客户端的握手字节
	if _, err := io.ReadFull(data, make([]byte, 1)); err != nil {
		return fmt.Errorf("数据流握手失败: %w", err)
	}
	log.Printf("数据流已建立，开始转发")

	// 8. 双向搬运，直到任一端断开
	if err := tunnel.Pipe(ctx, dev, data); err != nil {
		return fmt.Errorf("pipe 退出: %w", err)
	}
	log.Printf("隧道已关闭")
	return nil
}

// ============ 客户端 ============

func runClient(ctx context.Context) error {
	// 1. 连接服务端
	conn, err := quic.DialAddr(ctx, *addr, generateTLSConfig(), quicConf)
	if err != nil {
		return fmt.Errorf("连接服务端失败: %w", err)
	}
	defer conn.CloseWithError(0, "")
	log.Printf("已连接到 %s", *addr)

	// 2. 控制流：读取分配的虚拟 IP
	// 2. 控制流：读取分配的虚拟 IP
	ctrl, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return fmt.Errorf("打开控制流失败: %w", err)
	}
	// ★ 关键：写一个字节，让服务端能 AcceptStream 到这个流
	if _, err := ctrl.Write([]byte{0x00}); err != nil {
		return fmt.Errorf("发送控制握手失败: %w", err)
	}

	buf := make([]byte, 64)
	n, err := ctrl.Read(buf)
	if err != nil {
		return fmt.Errorf("读取虚拟 IP 失败: %w", err)
	}

	virtualIP := string(buf[:n])
	ctrl.Close()
	log.Printf("获得虚拟 IP: %s", virtualIP)

	// 3. 创建客户端 TUN（IP = 分配到的 IP）
	dev, err := tun.OpenTun(ctx, *tunName, virtualIP, *cidr)
	if err != nil {
		return fmt.Errorf("创建 TUN 失败: %w", err)
	}
	defer dev.Close()

	// 4. 数据流
	data, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return fmt.Errorf("打开数据流失败: %w", err)
	}
	// ★ 数据流握手：写一个字节让服务端能 AcceptStream
	if _, err := data.Write([]byte{0x00}); err != nil {
		return fmt.Errorf("数据流握手失败: %w", err)
	}
	log.Printf("数据流已建立，开始转发")

	// 5. 双向搬运
	if err := tunnel.Pipe(ctx, dev, data); err != nil {
		return fmt.Errorf("pipe 退出: %w", err)
	}
	log.Printf("隧道已关闭")
	return nil
}

// ============ 自签 TLS 配置（演示用） ============

func generateTLSConfig() *tls.Config {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "jetty-tunnel"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		panic(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		panic(err)
	}
	return &tls.Config{
		Certificates:       []tls.Certificate{cert},
		NextProtos:         []string{"jetty-tunnel"},
		InsecureSkipVerify: true, // 生产环境应校验对端证书
	}
}
