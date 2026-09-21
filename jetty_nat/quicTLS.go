package JettyNat

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"time"

	"github.com/quic-go/quic-go"
)

func GenTLSConfig() *tls.Config {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     []string{"p2p"},
	}

	certDER, _ := x509.CreateCertificate(
		rand.Reader, &tmpl, &tmpl, &key.PublicKey, key,
	)

	return &tls.Config{
		Certificates: []tls.Certificate{
			{
				Certificate: [][]byte{certDER},
				PrivateKey:  key,
			},
		},
		NextProtos:         []string{"p2p"},
		InsecureSkipVerify: true,
	}
}

func GetQUICConfig() *quic.Config {

	cfg := &quic.Config{
		KeepAlivePeriod:                2 * time.Second,
		MaxIdleTimeout:                 20 * time.Second,
		InitialStreamReceiveWindow:     512 * 1024,
		MaxStreamReceiveWindow:         2 * 1024 * 1024,
		InitialConnectionReceiveWindow: 20 * 1024 * 1024,
		MaxConnectionReceiveWindow:     100 * 1024 * 1024,
		EnableDatagrams:                true,
		MaxIncomingStreams:             100000,
		MaxIncomingUniStreams:          100000,
	}

	return cfg
}
