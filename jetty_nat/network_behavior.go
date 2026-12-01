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

package JettyNat

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/pion/stun/v3"
)

const DefaultSTUNServer = "stunserver2025.stunprotocol.org:3478"

var (
	ErrBehaviorDiscoveryUnsupported = errors.New("STUN server does not support RFC 5780 behavior discovery")
	errSTUNTimeout                  = errors.New("STUN response timeout")
)

// DetectNetwork tests IPv4 NAT mapping/filtering on separate diagnostic sockets.
// It never reads or advertises the QUIC socket, and needs no external utilities.
// Partial results remain available on error; timeout alone never means no NAT.
func DetectNetwork(ctx context.Context, server string) (NetworkDiagnostic, error) {
	return detectNetwork(ctx, server, time.Second)
}

func detectNetwork(ctx context.Context, server string, timeout time.Duration) (result NetworkDiagnostic, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	result = NetworkDiagnostic{State: "unavailable", Mapping: "unknown", Filtering: "unknown", Server: server}
	defer func() {
		result.CheckedAt = time.Now()
		if err != nil {
			result.Detail = err.Error()
		}
	}()
	primary, err := resolveSTUN(ctx, server)
	if err != nil {
		return result, err
	}
	mappingSocket, err := openProbeSocket(ctx)
	if err != nil {
		return result, err
	}
	defer mappingSocket.Close()
	first, err := mappingSocket.exchange(ctx, primary, primary, 0, timeout)
	if err != nil {
		return result, err
	}
	result.State, result.Reachable, result.MappedAddr = "partial", true, first.mapped.String()
	other := first.other
	if other == nil || other.IP.Equal(primary.IP) || other.Port == primary.Port {
		result.State = "unsupported"
		return result, ErrBehaviorDiscoveryUnsupported
	}
	secondary := &net.UDPAddr{IP: other.IP, Port: primary.Port}
	second, err := mappingSocket.exchange(ctx, secondary, secondary, 0, timeout)
	if err != nil {
		return result, fmt.Errorf("alternate IP probe: %w", err)
	}
	if sameEndpoint(first.mapped, second.mapped) {
		result.Mapping = "endpoint_independent"
	} else {
		third, e := mappingSocket.exchange(ctx, other, other, 0, timeout)
		if e != nil {
			return result, fmt.Errorf("alternate port probe: %w", e)
		}
		if sameEndpoint(second.mapped, third.mapped) {
			result.Mapping = "address_dependent"
		} else {
			result.Mapping = "address_and_port_dependent"
		}
	}
	// Validate both alternate ports independently before interpreting changed-
	// source timeouts as filtering; use only the mapping socket for this.
	for _, endpoint := range []*net.UDPAddr{other, {IP: primary.IP, Port: other.Port}} {
		if _, e := mappingSocket.exchange(ctx, endpoint, endpoint, 0, timeout); e != nil {
			return result, fmt.Errorf("alternate endpoint control probe: %w", e)
		}
	}
	// A fresh socket prevents the preceding alternate-IP probes from opening
	// filters and making a restrictive network appear permissive.
	filterSocket, err := openProbeSocket(ctx)
	if err != nil {
		return result, err
	}
	defer filterSocket.Close()
	baseline, err := filterSocket.exchange(ctx, primary, primary, 0, timeout)
	if err != nil {
		return result, fmt.Errorf("filter baseline: %w", err)
	}
	if !sameEndpoint(baseline.other, other) {
		return result, errors.New("STUN alternate endpoint changed during discovery")
	}
	_, err = filterSocket.exchange(ctx, primary, other, 6, timeout)
	if err == nil {
		result.Filtering = "endpoint_independent"
	} else if errors.Is(err, errSTUNTimeout) {
		expected := &net.UDPAddr{IP: primary.IP, Port: other.Port}
		_, err = filterSocket.exchange(ctx, primary, expected, 2, timeout)
		if err == nil {
			result.Filtering = "address_dependent"
		} else if errors.Is(err, errSTUNTimeout) {
			result.Filtering = "address_and_port_dependent"
		} else {
			return result, err
		}
	} else {
		return result, err
	}
	// A control reply distinguishes a dead network path from filtering timeouts.
	if result.Filtering != "endpoint_independent" {
		if _, e := filterSocket.exchange(ctx, primary, primary, 0, timeout); e != nil {
			result.Filtering = "unknown"
			return result, fmt.Errorf("filter control probe: %w", e)
		}
	}
	result.State, err = "complete", nil
	return result, nil
}

func resolveSTUN(ctx context.Context, server string) (*net.UDPAddr, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	host, portText, err := net.SplitHostPort(server)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 || host == "" {
		return nil, errors.New("STUN endpoint must be host:port with port 1..65535")
	}
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", host)
	if err != nil {
		return nil, fmt.Errorf("resolve STUN IPv4: %w", err)
	}
	if len(ips) == 0 {
		return nil, errors.New("STUN server has no IPv4 address")
	}
	return &net.UDPAddr{IP: ips[0], Port: port}, nil
}

type probeSocket struct {
	*net.UDPConn
	stop func() bool
}

func openProbeSocket(ctx context.Context) (*probeSocket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		return nil, err
	}
	return &probeSocket{UDPConn: conn, stop: context.AfterFunc(ctx, func() { _ = conn.Close() })}, nil
}
func (s *probeSocket) Close() error { s.stop(); return s.UDPConn.Close() }

type bindingResponse struct{ mapped, other *net.UDPAddr }

func (s *probeSocket) exchange(ctx context.Context, target, expected *net.UDPAddr, change uint32, timeout time.Duration) (bindingResponse, error) {
	request, err := stun.Build(stun.TransactionID, stun.BindingRequest)
	if err != nil {
		return bindingResponse{}, err
	}
	if change != 0 {
		value := make([]byte, 4)
		binary.BigEndian.PutUint32(value, change)
		request.Add(stun.AttrChangeRequest, value)
	}
	buf := make([]byte, 2048)
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return bindingResponse{}, err
		}
		deadline := time.Now().Add(timeout)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		if err := s.SetDeadline(deadline); err != nil {
			return bindingResponse{}, err
		}
		if _, err := s.WriteToUDP(request.Raw, target); err != nil {
			if ctx.Err() != nil {
				return bindingResponse{}, ctx.Err()
			}
			return bindingResponse{}, err
		}
		for {
			n, source, err := s.ReadFromUDP(buf)
			if err != nil {
				if ctx.Err() != nil {
					return bindingResponse{}, ctx.Err()
				}
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					break
				}
				return bindingResponse{}, err
			}
			if !sameEndpoint(source, expected) && !sameEndpoint(source, target) {
				continue
			}
			response := &stun.Message{Raw: append([]byte(nil), buf[:n]...)}
			if response.Decode() != nil || response.TransactionID != request.TransactionID {
				continue
			}
			if response.Type != stun.BindingSuccess {
				return bindingResponse{}, ErrInvalidSTUNResponse
			}
			if !sameEndpoint(source, expected) {
				return bindingResponse{}, ErrBehaviorDiscoveryUnsupported
			}
			var mapped stun.XORMappedAddress
			if mapped.GetFrom(response) != nil || mapped.IP.To4() == nil || mapped.Port == 0 {
				return bindingResponse{}, ErrInvalidSTUNResponse
			}
			result := bindingResponse{mapped: &net.UDPAddr{IP: mapped.IP, Port: mapped.Port}}
			var other stun.OtherAddress
			if other.GetFrom(response) == nil && other.IP.To4() != nil && !other.IP.IsUnspecified() && !other.IP.IsMulticast() && other.Port != 0 {
				result.other = &net.UDPAddr{IP: other.IP, Port: other.Port}
			}
			return result, nil
		}
	}
	return bindingResponse{}, errSTUNTimeout
}
func sameEndpoint(a, b *net.UDPAddr) bool {
	return a != nil && b != nil && a.IP.Equal(b.IP) && a.Port == b.Port
}
