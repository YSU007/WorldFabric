package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

const maxJoinTokenFileSize = 4 << 10

func resolveJoinToken(flags *flag.FlagSet, token, path string) (string, error) {
	var explicitToken, explicitFile bool
	flags.Visit(func(option *flag.Flag) {
		switch option.Name {
		case "join-token":
			explicitToken = true
		case "join-token-file":
			explicitFile = true
		}
	})
	if explicitToken && explicitFile {
		return "", errors.New("provide only one of -join-token and -join-token-file")
	}
	if explicitFile {
		return readJoinTokenFile(path)
	}
	if explicitToken {
		return token, nil
	}
	return os.Getenv("DWE_JOIN_TOKEN"), nil
}

func readJoinTokenFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("locate join token file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("join token file must be a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open join token file: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxJoinTokenFileSize+1))
	if err != nil {
		return "", fmt.Errorf("read join token file: %w", err)
	}
	if len(data) > maxJoinTokenFileSize {
		return "", fmt.Errorf("join token file exceeds %d bytes", maxJoinTokenFileSize)
	}
	token := strings.TrimSpace(string(data))
	if token == "" || strings.ContainsAny(token, "\r\n\x00") {
		return "", errors.New("join token file must contain a single nonempty credential")
	}
	return token, nil
}
