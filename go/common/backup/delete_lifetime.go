// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backup

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// DeleteLifetimeSocket is on the same private volume as the control socket.
func DeleteLifetimeSocket(control string) string {
	return filepath.Join(filepath.Dir(control), "delete.sock")
}

const DeleteQuiet byte = 1

// OfferDeleteLifetime transfers the two child-side pipe ends. The caller keeps
// the cancellation writer and proof reader. Registration alone cannot dispatch.
func OfferDeleteLifetime(ctx context.Context, control, instance, run string) (*os.File, *os.File, error) {
	lifetime, cancel, err := os.Pipe()
	if err != nil {
		return nil, nil, err
	}
	proof, notify, err := os.Pipe()
	if err != nil {
		lifetime.Close()
		cancel.Close()
		return nil, nil, err
	}
	defer lifetime.Close()
	defer notify.Close()
	if err := sendDeletePipes(ctx, control, instance, run, lifetime, notify); err != nil {
		cancel.Close()
		proof.Close()
		return nil, nil, err
	}
	return cancel, proof, nil
}

func sendDeletePipes(ctx context.Context, control, instance, run string, lifetime, notify *os.File) error {
	d := net.Dialer{}
	conn, err := d.DialContext(ctx, "unix", DeleteLifetimeSocket(control))
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	socket := conn.(*net.UnixConn)
	payload := []byte(instance + "\n" + run + "\n")
	rights := unix.UnixRights(int(lifetime.Fd()), int(notify.Fd()))
	n, oobn, err := socket.WriteMsgUnix(payload, rights, nil)
	if err != nil {
		return err
	}
	if n != len(payload) || oobn != len(rights) {
		return io.ErrShortWrite
	}
	var ack [1]byte
	_, err = io.ReadFull(conn, ack[:])
	if err == nil && ack[0] != DeleteQuiet {
		return errors.New("sidecar refused delete registration")
	}
	return err
}

// ReceiveDeleteLifetime reads one small registration frame. Pipe descriptors
// are delivered with the first bytes and never survive an unrelated exec.
func ReceiveDeleteLifetime(socket *net.UnixConn) (instance, run string, lifetime, notify *os.File, err error) {
	if err := socket.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		return "", "", nil, nil, err
	}
	buf, oob := make([]byte, 200), make([]byte, unix.CmsgSpace(8))
	n, on, flags, err := readDeleteRights(socket, buf, oob)
	if err != nil {
		return "", "", nil, nil, err
	}
	messages, err := unix.ParseSocketControlMessage(oob[:on])
	if err != nil {
		return "", "", nil, nil, err
	}
	var fds []int
	for _, msg := range messages {
		if rights, err := unix.ParseUnixRights(&msg); err == nil {
			fds = append(fds, rights...)
		}
	}
	defer func() {
		if lifetime == nil {
			for _, fd := range fds {
				_ = unix.Close(fd)
			}
		}
	}()
	for _, fd := range fds {
		unix.CloseOnExec(fd)
	}
	frame := string(buf[:n])
	for strings.Count(frame, "\n") < 2 && len(frame) < 200 {
		n, err := socket.Read(buf[:200-len(frame)])
		if err != nil {
			return "", "", nil, nil, err
		}
		frame += string(buf[:n])
	}
	fields := strings.Split(frame, "\n")
	if flags&unix.MSG_CTRUNC != 0 || len(fds) != 2 || len(fields) != 3 || fields[2] != "" || fields[0] == "" || fields[1] == "" {
		return "", "", nil, nil, errors.New("invalid delete lifetime registration")
	}
	for i, fd := range fds {
		var st unix.Stat_t
		access, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		if err != nil || unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO || access&unix.O_ACCMODE != []int{unix.O_RDONLY, unix.O_WRONLY}[i] {
			return "", "", nil, nil, errors.New("delete lifetime registration requires directed pipe ends")
		}
	}
	return fields[0], fields[1], os.NewFile(uintptr(fds[0]), "delete-cancel"), os.NewFile(uintptr(fds[1]), "delete-proof"), nil
}
