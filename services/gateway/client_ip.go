package main

import (
	"fmt"
	"net/netip"
	"strings"

	"github.com/gofiber/fiber/v3"
)

// trustedProxies resolves the client IP from the direct TCP peer unless that
// peer is explicitly trusted, in which case X-Forwarded-For is walked from
// right to left to the first untrusted hop. Forged headers are ignored.
type trustedProxies struct {
	prefixes []netip.Prefix
}

func parseTrustedProxies(raw string) (trustedProxies, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return trustedProxies{}, nil
	}
	var prefixes []netip.Prefix
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return trustedProxies{}, fmt.Errorf("empty entry in trusted proxies")
		}
		if strings.Contains(entry, "/") {
			p, err := netip.ParsePrefix(entry)
			if err != nil {
				return trustedProxies{}, fmt.Errorf("invalid CIDR %q: %w", entry, err)
			}
			prefixes = append(prefixes, netip.PrefixFrom(p.Addr().Unmap(), p.Bits()).Masked())
			continue
		}
		addr, err := netip.ParseAddr(entry)
		if err != nil {
			return trustedProxies{}, fmt.Errorf("invalid IP %q: %w", entry, err)
		}
		addr = addr.Unmap()
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return trustedProxies{prefixes: prefixes}, nil
}

func (p trustedProxies) contains(addr netip.Addr) bool {
	addr = addr.Unmap()
	for _, prefix := range p.prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func (p trustedProxies) clientIP(c fiber.Ctx) string {
	remoteStr := c.IP()
	remote, err := netip.ParseAddr(remoteStr)
	if err != nil {
		return remoteStr
	}
	remote = remote.Unmap()
	if !p.contains(remote) {
		return remote.String()
	}

	headers := c.Request().Header.PeekAll("X-Forwarded-For")
	if len(headers) == 0 {
		return remote.String()
	}
	var hops []string
	for _, h := range headers {
		for _, part := range strings.Split(string(h), ",") {
			hops = append(hops, strings.TrimSpace(part))
		}
	}
	lastValid := remote
	for i := len(hops) - 1; i >= 0; i-- {
		addr, err := netip.ParseAddr(hops[i])
		if err != nil {
			return lastValid.String()
		}
		addr = addr.Unmap()
		if !p.contains(addr) {
			return addr.String()
		}
		lastValid = addr
	}
	return lastValid.String()
}
