package engine

import (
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
		NotBefore:   time.Now(),
		NotAfter:    time.Now().Add(365 * 24 * time.Hour), // 有效期 1 年
		KeyUsage:    x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, // 限制只发给本地
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return tls.Certificate{}, err
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})

	return tls.X509KeyPair(certPEM, keyPEM)
}

// StartAPIServer 启动核心引擎的常驻 HTTPS 监听循环
func StartAPIServer(addr string, passkey string) error {
	CorePassKey = passkey

	// 路由注册保持不变...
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

		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.Write([]byte(`{"success":false,"message":"读取请求失败"}`))
			return
		}
		defer r.Body.Close()

		response := Dispatch(body, r)
		respBytes, _ := json.Marshal(response)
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
		},
	}

	logger.Sugar.Infof("核心 API 监听引擎已启动 (HTTPS模式)，正在监听: https://%s", addr)

	if err := server.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Sugar.Errorf("API 服务器异常退出: %v", err)
		return err
	}
	return nil
}

// CorePassKey 核心启动时，从 config.ini 里读出来的正确密钥
var CorePassKey string

// checkAuth 统一的鉴权拦截器 (防计时攻击)
func checkAuth(r *http.Request) bool {
	clientKey := r.Header.Get("X-Gullix-Key")

	if subtle.ConstantTimeCompare([]byte(clientKey), []byte(CorePassKey)) == 1 {
		return true
	}
	return false
}
