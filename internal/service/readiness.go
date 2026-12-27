package service

import (
	"context"
	"time"

	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
)

// Probe checks one component of a replica's readiness (Flow 09 §9.10). It
// must give up when its context ends; the answer does not wait for it anyway.
type Probe struct {
	Name  string
	Check func(context.Context) error
}

// Require adds a readiness requirement that holds while any of its
// alternatives passes. Call it while registering routes, as for Report.
func (r *Resources) Require(alternatives ...Probe) {
	r.requirements = append(r.requirements, alternatives)
}

// Report adds a component whose outage is partial: shown, never blocking.
func (r *Resources) Report(probe Probe) { r.partial = append(r.partial, probe) }

type readinessReport struct {
	Status     string            `json:"status"`
	Components map[string]string `json:"components"`
}

// readiness answers GET /readyz: 200 when every requirement holds and 503 when one
// does not, within READINESS_TIMEOUT even if a dependency hangs. It names each
// component's state alone, never an error or an address.
func (r *Resources) readiness() (fiber.Handler, error) {
	timeout, err := config.Duration("READINESS_TIMEOUT", 2*time.Second)
	if err != nil {
		return nil, err
	}
	return func(c fiber.Ctx) error {
		var probes []Probe
		for _, alternatives := range r.requirements {
			probes = append(probes, alternatives...)
		}
		up := check(c.Context(), timeout, append(probes, r.partial...))
		report := readinessReport{Status: "ready", Components: make(map[string]string, len(up))}
		for name, ok := range up {
			report.Components[name] = map[bool]string{true: "up", false: "down"}[ok]
		}
		status := fiber.StatusOK
		for _, alternatives := range r.requirements {
			held := false
			for _, probe := range alternatives {
				held = held || up[probe.Name]
			}
			if !held {
				report.Status, status = "not_ready", fiber.StatusServiceUnavailable
			}
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		return c.Status(status).JSON(report)
	}, nil
}

// check runs every probe at once and counts as down what has not passed when
// the timeout ends.
func check(parent context.Context, timeout time.Duration, probes []Probe) map[string]bool {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	type result struct {
		name string
		ok   bool
	}
	results := make(chan result, len(probes)) // A late probe never blocks.
	for _, probe := range probes {
		go func() { results <- result{probe.Name, probe.Check(ctx) == nil} }()
	}
	up := make(map[string]bool, len(probes))
	for _, probe := range probes {
		up[probe.Name] = false
	}
	for range probes {
		select {
		case res := <-results:
			up[res.name] = res.ok
		case <-ctx.Done():
			return up
		}
	}
	return up
}
