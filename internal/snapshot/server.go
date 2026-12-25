// Package snapshot lets a consumer copy a producer's current state when the
// stream no longer has the events for it (Flow 06 §6.12). The producer keeps
// each copy in its own tables, so that any replica can serve any page of it.
package snapshot

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type page struct {
	Items      []json.RawMessage `json:"items"`
	NextCursor *string           `json:"next_cursor"`
}

var errExpired = errors.New("snapshot expired")

// Server answers the pages of one snapshot route.
type Server struct {
	pool             *pgxpool.Pool
	snapshots, items string
	rows             string
	lifetime         time.Duration
	timeout          time.Duration
	pageSize         int64
}

// NewServer keeps snapshots in schema's snapshots and snapshot_items tables.
// rows is a query, written by the owner, whose every row is one item. It reads
// SNAPSHOT_LIFETIME, SNAPSHOT_TIMEOUT and SNAPSHOT_PAGE_SIZE.
func NewServer(pool *pgxpool.Pool, schema, rows string) (*Server, error) {
	s := &Server{pool: pool, rows: rows,
		snapshots: pgx.Identifier{schema, "snapshots"}.Sanitize(),
		items:     pgx.Identifier{schema, "snapshot_items"}.Sanitize(),
	}
	var err error
	if s.lifetime, err = config.Duration("SNAPSHOT_LIFETIME", 5*time.Minute); err != nil {
		return nil, err
	}
	if s.timeout, err = config.Duration("SNAPSHOT_TIMEOUT", 10*time.Second); err != nil {
		return nil, err
	}
	size, err := config.PositiveInt("SNAPSHOT_PAGE_SIZE", 1000)
	s.pageSize = int64(size)
	return s, err
}

// Handle takes a new snapshot, or continues the one that ?cursor= names.
func (s *Server) Handle(c fiber.Ctx) error {
	ctx, cancel := context.WithTimeout(c.Context(), s.timeout)
	defer cancel()
	var id uuid.UUID
	var after int64
	var err error
	if cursor := c.Query("cursor"); cursor != "" {
		if id, after, err = parseCursor(cursor); err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
		}
	} else if id, err = s.take(ctx); err != nil {
		telemetry.Logger(ctx).Error("snapshot not taken", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}
	p, err := s.read(ctx, id, after)
	if errors.Is(err, errExpired) {
		return c.Status(fiber.StatusGone).JSON(fiber.Map{"code": "SNAPSHOT_EXPIRED"})
	}
	if err != nil {
		telemetry.Logger(ctx).Error("snapshot not read", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}
	return c.JSON(p)
}

// take copies every row in one statement, and so as of one moment.
func (s *Server) take(ctx context.Context) (uuid.UUID, error) {
	id := uuid.New()
	return id, pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM `+s.snapshots+` WHERE expires_at <= now()`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO `+s.snapshots+` (id, expires_at)
			VALUES ($1, now() + make_interval(secs => $2))`, id, s.lifetime.Seconds()); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO `+s.items+` (snapshot_id, position, item)
			SELECT $1, row_number() OVER (), to_jsonb(r) FROM (`+s.rows+`) AS r`, id)
		return err
	})
}

// read returns the items after a position. One statement covers the expiry
// check too, so a page is never cut short by a concurrent cleanup.
func (s *Server) read(ctx context.Context, id uuid.UUID, after int64) (page, error) {
	rows, err := s.pool.Query(ctx, `SELECT i.item
		FROM `+s.snapshots+` AS s
		LEFT JOIN `+s.items+` AS i ON i.snapshot_id = s.id AND i.position > $2 AND i.position <= $3
		WHERE s.id = $1 AND s.expires_at > now()
		ORDER BY i.position`, id, after, after+s.pageSize+1)
	if err != nil {
		return page{}, err
	}
	items, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return page{}, err
	}
	if len(items) == 0 {
		return page{}, errExpired
	}
	p := page{Items: []json.RawMessage{}}
	for i, item := range items {
		if int64(i) == s.pageSize {
			next := formatCursor(id, after+s.pageSize)
			p.NextCursor = &next
			break
		}
		if item != nil { // Null stands for no items at all.
			p.Items = append(p.Items, item)
		}
	}
	return p, nil
}

func formatCursor(id uuid.UUID, after int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte(id.String() + ":" + strconv.FormatInt(after, 10)))
}

func parseCursor(cursor string) (uuid.UUID, int64, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return uuid.Nil, 0, err
	}
	name, position, _ := strings.Cut(string(raw), ":")
	id, err := uuid.Parse(name)
	if err != nil {
		return uuid.Nil, 0, err
	}
	after, err := strconv.ParseInt(position, 10, 32)
	if err != nil || after < 0 {
		return uuid.Nil, 0, errors.New("invalid position")
	}
	return id, after, nil
}
