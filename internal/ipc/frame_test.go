package ipc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

type oneByteReader struct{ r io.Reader }

func (r oneByteReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.r.Read(p)
}

type shortWriter struct{ bytes.Buffer }

func (w *shortWriter) Write(p []byte) (int, error) {
	if len(p) > 2 {
		p = p[:2]
	}
	return w.Buffer.Write(p)
}

func TestFrameRoundTripAndFragmentedRead(t *testing.T) {
	var wire bytes.Buffer
	want := []byte(`{"message_type":"REGISTER_PROCESS"}`)
	if err := WriteFrame(&wire, want, 1024); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(oneByteReader{r: &wire}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestFrameReadsCoalescedMessagesSeparately(t *testing.T) {
	var wire bytes.Buffer
	for _, body := range [][]byte{[]byte("first"), []byte("second")} {
		if err := WriteFrame(&wire, body, 1024); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range [][]byte{[]byte("first"), []byte("second")} {
		got, err := ReadFrame(&wire, 1024)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}

func TestFrameRejectsEmptyAndOversizedBodies(t *testing.T) {
	if err := WriteFrame(io.Discard, nil, 10); !errors.Is(err, ErrEmptyFrame) {
		t.Fatalf("empty write error = %v", err)
	}
	var wire bytes.Buffer
	if err := WriteFrame(&wire, []byte("01234567890"), 10); !errors.Is(err, ErrFrameTooBig) {
		t.Fatalf("oversized write error = %v", err)
	}

	var header [4]byte
	binary.BigEndian.PutUint32(header[:], 11)
	if _, err := ReadFrame(bytes.NewReader(header[:]), 10); !errors.Is(err, ErrFrameTooBig) {
		t.Fatalf("oversized read error = %v", err)
	}
}

func TestFrameRejectsTruncatedHeaderAndBody(t *testing.T) {
	if _, err := ReadFrame(bytes.NewReader([]byte{0, 0}), 10); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated header error = %v", err)
	}
	wire := []byte{0, 0, 0, 4, 'a', 'b'}
	if _, err := ReadFrame(bytes.NewReader(wire), 10); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated body error = %v", err)
	}
}

func TestFrameWritesThroughShortWriter(t *testing.T) {
	w := &shortWriter{}
	body := []byte("partial writer")
	if err := WriteFrame(w, body, 1024); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(bytes.NewReader(w.Bytes()), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("got %q, want %q", got, body)
	}
}
