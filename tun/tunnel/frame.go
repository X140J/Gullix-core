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
	"encoding/binary"
	"fmt"
	"io"
)

const (
	// MaxPacketSize IP 包最大长度，留一点余量防止异常包
	MaxPacketSize = 65535
	// FrameHeaderSize 帧头长度：2 字节大端长度
	FrameHeaderSize = 2
)

// WriteFrame 写入一个帧：[2字节长度][数据]
func WriteFrame(w io.Writer, data []byte) error {
	if len(data) > MaxPacketSize {
		return fmt.Errorf("帧过大: %d > %d", len(data), MaxPacketSize)
	}
	var header [FrameHeaderSize]byte
	binary.BigEndian.PutUint16(header[:], uint16(len(data)))
	// 用 net.Buffers 或两次 Write 都行，这里直接两次 Write
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	return nil
}

// ReadFrame 读取一个帧，data 由调用方提供缓冲区
func ReadFrame(r io.Reader, buf []byte) (int, error) {
	var header [FrameHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, err
	}
	length := int(binary.BigEndian.Uint16(header[:]))
	if length == 0 {
		return 0, fmt.Errorf("非法帧长度 0")
	}
	if length > len(buf) {
		return 0, fmt.Errorf("帧长度 %d 超过缓冲区 %d", length, len(buf))
	}
	if _, err := io.ReadFull(r, buf[:length]); err != nil {
		return 0, err
	}
	return length, nil
}
