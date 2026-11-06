package engine

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"sync"
	"time"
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
