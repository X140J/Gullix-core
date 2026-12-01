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
	"errors"
	"time"
)

const stunHeaderSize = 20

var ErrInvalidSTUNResponse = errors.New("invalid STUN binding response")

// NetworkDiagnostic describes independent diagnostic sockets, not QUIC's port.
// Classification is an observation of the tested IPv4 path, not a P2P guarantee.
type NetworkDiagnostic struct {
	State      string
	Reachable  bool
	MappedAddr string
	Mapping    string
	Filtering  string
	Server     string
	CheckedAt  time.Time
	Detail     string
}

// ProbeSTUN observes an IPv4 mapped endpoint without attempting classification.
func ProbeSTUN(ctx context.Context, server string) (result NetworkDiagnostic, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result = NetworkDiagnostic{State: "unavailable", Mapping: "unknown", Filtering: "unknown", Server: server}
	defer func() {
		result.CheckedAt = time.Now()
		if err != nil {
			result.Detail = err.Error()
		}
	}()
	address, err := resolveSTUN(ctx, server)
	if err != nil {
		return result, err
	}
	socket, err := openProbeSocket(ctx)
	if err != nil {
		return result, err
	}
	defer socket.Close()
	response, err := socket.exchange(ctx, address, address, 0, time.Second)
	if err != nil {
		return result, err
	}
	result.State, result.Reachable, result.MappedAddr = "binding_only", true, response.mapped.String()
	return result, nil
}
