// Copyright 2026 horusdb
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bufio"
	"sync"
)

var bufioReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, 4096)
	},
}

var bufioWriterPool = sync.Pool{
	New: func() any {
		return bufio.NewWriterSize(nil, 4096)
	},
}
