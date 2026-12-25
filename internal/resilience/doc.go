// Package resilience holds what keeps a slow dependency from taking a service
// down with it: bounded waiting and load shedding per operation group (Flow 07
// §7.6), and circuit breakers and retry policies.
package resilience
