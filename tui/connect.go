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

package tui

import (
	"context"
	"core/core_grpc"
	"fmt"
	"time"
)

func (m *bashMrg) Connect(target string) error {
	ctx, cancel := context.WithTimeout(m.ctx, 90*time.Second)
	defer cancel()
	response, err := m.client.Connect(ctx, &core_grpc.ConnectRequest{Target: target})
	if err != nil {
		return err
	}
	if response == nil {
		return fmt.Errorf("Core returned an empty connection response")
	}
	if !response.Success {
		return fmt.Errorf("Connection rejected: %s", response.Message)
	}
	return nil
}
