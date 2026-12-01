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

package tunnel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"core/tun"
)

// Pipe 在 TUN 设备和 stream 之间双向搬运 IP 包
// 任一侧出错或 ctx 取消时，两侧都会退出
func Pipe(ctx context.Context, dev tun.Device, stream io.ReadWriteCloser) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg    sync.WaitGroup
		once  sync.Once
		errCh = make(chan error, 2)
	)

	cleanup := func() {
		once.Do(func() {
			_ = stream.Close()
		})
	}

	run := func(name string, fn func() error) {
		defer wg.Done()
		if err := fn(); err != nil {
			select {
			case errCh <- fmt.Errorf("%s: %w", name, err):
			default:
			}
			cancel()
			cleanup()
		}
	}

	wg.Add(2)
	go run("TUN→Stream", func() error { return tunToStream(ctx, dev, stream) })
	go run("Stream→TUN", func() error { return streamToTun(ctx, dev, stream) })

	wg.Wait()
	close(errCh)

	var firstErr error
	for err := range errCh {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// tunToStream 从 TUN 读 IP 包，封帧后写入 stream
func tunToStream(ctx context.Context, dev tun.Device, stream io.Writer) error {
	buf := make([]byte, MaxPacketSize)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		n, err := dev.Read(buf)
		if err != nil {
			// dev 被 Close 打断时返回的错误，属于正常退出
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("读 TUN 失败: %w", err)
		}
		if n == 0 {
			continue
		}

		if err := WriteFrame(stream, buf[:n]); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("写 stream 失败: %w", err)
		}
	}
}

// streamToTun 从 stream 读帧，解出 IP 包写入 TUN
func streamToTun(ctx context.Context, dev tun.Device, stream io.Reader) error {
	buf := make([]byte, MaxPacketSize)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		n, err := ReadFrame(stream, buf)
		if err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("读 stream 失败: %w", err)
		}

		if _, err := dev.Write(buf[:n]); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("写 TUN 失败: %w", err)
		}
	}
}
