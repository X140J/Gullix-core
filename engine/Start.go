package engine

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"sync"
	"time"

	"core/logger"
)

// generateMemoryTLSCert 动态生成仅供本次运行使用的内存级 HTTPS 证书
func generateMemoryTLSCert() (tls.Certificate, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return tls.Certificate{}, err
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject: pkix.Name{
			Organization: []string{"Gullix IPC Engine"},
		},
		// 原实现没有设置有效期，证书实际处于「永不可用」状态；
		// 这里补上合法区间，方便后续做证书固定/校验
		NotBefore:             time.Now().Add(-1 * time.Minute),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour), // 有效期 1 年
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")}, // 限制只发给本地
		DNSNames:              []string{"localhost"},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return tls.Certificate{}, err
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})

	return tls.X509KeyPair(certPEM, keyPEM)
}

// maxAPIRequestBody 限制本地 API 请求体大小，避免单个请求耗尽内存
const maxAPIRequestBody = 1 << 20 // 1 MiB

// StartAPIServer 启动核心引擎的常驻 HTTPS 监听循环
func StartAPIServer(ctx context.Context, wg *sync.WaitGroup, addr string) error {
	if CorePassKey == "" {
		err := errors.New("核心通信密钥为空，拒绝启动本地 API（请在 config/core.ini 配置 PassKey）")
		logger.Sugar.Error(err)
		return err
	}

	http.HandleFunc("/api/execute", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "OPTIONS" {
			return
		}

		if !checkAuth(r) {
			logger.Sugar.Warnf("非法 API 调用尝试，IP: %s", r.RemoteAddr)
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"success":false,"message":"身份验证失败：无效的通信密钥"}`))
			return
		}

		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			w.Write([]byte(`{"success":false,"message":"请使用 POST 方法"}`))
			return
		}

		if CoreManager == nil {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"success":false,"message":"核心状态不可用"}`))
			return
		}

		defer r.Body.Close()
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAPIRequestBody))
		if err != nil {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			w.Write([]byte(`{"success":false,"message":"请求体过大或读取失败"}`))
			return
		}

		response := Dispatch(body, r)
		respBytes, err := json.Marshal(response)
		if err != nil {
			logger.Sugar.Errorf("序列化响应失败: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"success":false,"message":"内部错误"}`))
			return
		}
		w.Write(respBytes)
	})

	http.HandleFunc("/api/events", EventStreamHandler)

	cert, err := generateMemoryTLSCert()
	if err != nil {
		logger.Sugar.Errorf("生成本地安全证书失败: %v", err)
		return err
	}

	server := &http.Server{
		Addr: addr,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		},
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		// 注意：不能设置 WriteTimeout，/api/events 是需要长时间保持的 SSE 连接
		IdleTimeout:    120 * time.Second,
		MaxHeaderBytes: 1 << 16,
	}

	logger.Sugar.Infof("核心 API 监听引擎已启动 (HTTPS模式)，正在监听: https://%s", addr)
	wg.Go(func() {
		<-ctx.Done()
		err := server.Close()
		if err != nil {
			logger.Sugar.Warnf("close API filed: %s", err)
		}
		logger.Sugar.Infof("核心 API 监听引擎已退出，Addr: %s", addr)
	})

	if err := server.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Sugar.Errorf("API 服务器异常退出: %v", err)
		return err
	}
	return nil
}

// CorePassKey 核心启动时，从 config.ini 里读出来的正确密钥
var CorePassKey string

var passKeyOnce sync.Once

// SetPassKey 由启动流程在开启任何监听之前唯一一次写入通信密钥，
// 避免 gRPC 与 HTTPS 两个启动路径并发写同一个全局变量。
func SetPassKey(key string) {
	passKeyOnce.Do(func() {
		CorePassKey = key
	})
}

// checkAuth 统一的鉴权拦截器 (防计时攻击)
func checkAuth(r *http.Request) bool {
	if CorePassKey == "" {
		return false
	}

	clientKey := r.Header.Get("X-Gullix-Key")
	if clientKey == "" || len(clientKey) != len(CorePassKey) {
		return false
	}

	return subtle.ConstantTimeCompare([]byte(clientKey), []byte(CorePassKey)) == 1
}
