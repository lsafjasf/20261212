// Package client is a small frame-protocol client used by the benchmark and
// tests.
package client

import (
	"errors"
	"io"
	"net"
	"time"

	"uid4/netd/internal/frame"
)

// Client owns one TCP connection and serializes writes.
type Client struct {
	conn    net.Conn
	writeMu chan struct{}
	readBuf []byte
}

// Dial opens a connection to addr.
func Dial(addr string) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	mu := make(chan struct{}, 1)
	mu <- struct{}{}
	return &Client{conn: conn, writeMu: mu}, nil
}

// Close releases the connection.
func (c *Client) Close() error { return c.conn.Close() }

// SetDeadline configures an I/O deadline, handy for tests.
func (c *Client) SetDeadline(t time.Time) { _ = c.conn.SetDeadline(t) }

// Send writes payload as one or more frames and reads back the echoed
// reassembled message. Bulk payloads are split into frame.MaxPayload chunks
// so the same code path covers small requests and large transfers.
func (c *Client) Send(priority uint8, payload []byte) ([]byte, error) {
	<-c.writeMu
	defer func() { c.writeMu <- struct{}{} }()

	if err := c.writeFrames(priority, payload); err != nil {
		return nil, err
	}
	return c.readMessage()
}

func (c *Client) writeFrames(priority uint8, payload []byte) error {
	var out []byte
	logicalLimit := frame.ChunkSize
	if len(payload) <= logicalLimit {
		out = frame.EncodeFrame(out, frame.FlagEOF|frame.FlagChecksum, priority, payload)
	} else {
		for off := 0; off < len(payload); {
			end := off + logicalLimit
			if end > len(payload) {
				end = len(payload)
			}
			flags := uint8(frame.FlagChecksum)
			if end == len(payload) {
				flags |= frame.FlagEOF
			}
			out = frame.EncodeFrame(out, flags, priority, payload[off:end])
			off = end
		}
	}
	_, err := c.conn.Write(out)
	return err
}

func (c *Client) readMessage() ([]byte, error) {
	var message []byte
	for {
		hdr, err := frame.ReadHeader(c.conn)
		if err != nil {
			return nil, err
		}
		c.readBuf, err = frame.ReadPayload(c.conn, hdr, c.readBuf[:0])
		if err != nil {
			return nil, err
		}
		message = append(message, c.readBuf...)
		if hdr.Flags&frame.FlagError != 0 {
			return nil, errors.New("server error: " + string(message))
		}
		if hdr.EOF() {
			return message, nil
		}
	}
}

// RawConn exposes the underlying connection for fault-injection tests.
func (c *Client) RawConn() net.Conn { return c.conn }

// WriteRaw bypasses framing so tests can inject truncated or malformed bytes.
func (c *Client) WriteRaw(p []byte) error {
	<-c.writeMu
	defer func() { c.writeMu <- struct{}{} }()
	_, err := c.conn.Write(p)
	return err
}

// DrainFor closes the write side and discards remaining bytes until EOF,
// returning any unexpected read error.
func (c *Client) DrainFor(d time.Duration) error {
	_ = c.conn.SetReadDeadline(time.Now().Add(d))
	buf := make([]byte, 4096)
	for {
		if _, err := c.conn.Read(buf); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			if isTimeout(err) {
				return nil
			}
			return err
		}
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
