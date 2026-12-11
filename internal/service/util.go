package service

import (
	"encoding/base64"
	"net/http"
	"strconv"
)

func parseRange(w http.ResponseWriter, r *http.Request) (off, length int64, ok bool) {
	var err error
	off, err = strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if err != nil || off < 0 {
		writeError(w, http.StatusBadRequest, "bad_offset", "offset must be a non-negative integer")
		return 0, 0, false
	}
	length, err = strconv.ParseInt(r.URL.Query().Get("length"), 10, 64)
	if err != nil || length <= 0 {
		writeError(w, http.StatusBadRequest, "bad_length", "length must be a positive integer")
		return 0, 0, false
	}
	return off, length, true
}

func itoa(value int64) string { return strconv.FormatInt(value, 10) }

func base64Bytes(data []byte) string { return base64.StdEncoding.EncodeToString(data) }
