package util

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/google/uuid"
)

// UUIDFromBase64 decodes a URL-safe base64 UUID string into a uuid.UUID.
func UUIDFromBase64(encoded string) (uuid.UUID, error) {
	uuidBytes, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return uuid.Nil, fmt.Errorf("failed to decode base64 string '%s': %w", encoded, err)
	}
	id, err := uuid.FromBytes(uuidBytes)
	if err != nil {
		return uuid.Nil, fmt.Errorf("failed to create uuid from bytes: %w", err)
	}
	return id, nil
}

// ReadVarintBytes is a helper to read a varint-prefixed byte slice from a reader.
func ReadVarintBytes(r *bytes.Reader) ([]byte, error) {
	length, err := binary.ReadVarint(r)
	if err != nil {
		return nil, fmt.Errorf("could not read varint length: %w", err)
	}

	if length == -1 {
		return nil, nil // This represents a null byte array
	}

	if length < 0 {
		return nil, fmt.Errorf("invalid negative length for byte array: %d", length)
	}

	data := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, data); err != nil {
			return nil, fmt.Errorf("could not read %d bytes of data: %w", length, err)
		}
	}
	return data, nil
}

// ReadCompactString reads a compact string from a reader.
//
// A compact string is a varint for (length + 1), followed by the bytes.
// A length of -1 (uvarint 0) is a null string.
func ReadCompactString(r *bytes.Reader) (string, error) {
	// Read length + 1 as a uvarint
	lengthPlusOne, err := binary.ReadUvarint(r)
	if err != nil {
		return "", fmt.Errorf("could not read compact string length: %w", err)
	}

	if lengthPlusOne == 0 {
		// This is a null string
		return "", nil
	}

	length := lengthPlusOne - 1

	strBytes := make([]byte, length)
	if _, err := io.ReadFull(r, strBytes); err != nil {
		return "", fmt.Errorf("could not read %d bytes for compact string: %w", length, err)
	}

	return string(strBytes), nil
}
