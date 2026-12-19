package utils

import (
	"io"
	"sync"
	"sync/atomic"
)

type CloseHandler func(err error)

type IOReaderWrapper struct {
	reader         io.Reader
	pr             *io.PipeReader
	pw             *io.PipeWriter
	clientClosed   atomic.Bool
	closeOnce      sync.Once
	onClientClosed CloseHandler
}

func NewIOReaderWrapper(reader io.Reader) *IOReaderWrapper {
	return NewIOReaderWrapperWithCallback(reader, nil)
}

func NewIOReaderWrapperWithCallback(reader io.Reader, onClientClosed CloseHandler) *IOReaderWrapper {
	pr, pw := io.Pipe()
	wrapper := &IOReaderWrapper{
		reader:         reader,
		pr:             pr,
		pw:             pw,
		onClientClosed: onClientClosed,
	}
	if reader == nil {
		wrapper.clientClosed.Store(true)
		_ = pw.Close()
		if onClientClosed != nil {
			onClientClosed(io.EOF)
		}
		return wrapper
	}

	go func() {
		buf := make([]byte, 4096)
		var resultErr error
		for {
			n, rerr := wrapper.reader.Read(buf)
			if n > 0 {
				written := 0
				for written < n {
					wn, werr := pw.Write(buf[written:n])
					if werr != nil {
						resultErr = werr
						goto done
					}
					written += wn
				}
			}
			if rerr != nil {
				resultErr = rerr
				break
			}
		}
	done:
		_ = pw.Close()
		wrapper.clientClosed.Store(true)
		if wrapper.onClientClosed != nil {
			wrapper.onClientClosed(resultErr)
		}
	}()
	return wrapper
}

func (w *IOReaderWrapper) Read(p []byte) (int, error) {
	return w.pr.Read(p)
}

func (w *IOReaderWrapper) IsClosed() bool {
	return w.clientClosed.Load()
}

func (w *IOReaderWrapper) Close() error {
	var err error
	w.closeOnce.Do(func() {
		err = w.pr.Close()
		_ = w.pw.Close()
	})
	return err
}
